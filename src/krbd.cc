/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Inktank Storage, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <errno.h>
#include <fcntl.h>
#include <iostream>
#include <memory>
#include <optional>
#include <poll.h>
#include <regex>
#include <sstream>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <string>
#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <sys/types.h>
#include <tuple>
#include <unistd.h>
#include <utility>

#include "auth/KeyRing.h"
#include "common/ceph_context.h"
#include "common/errno.h"
#include "common/Formatter.h"
#include "common/module.h"
#include "common/run_cmd.h"
#include "common/safe_io.h"
#include "common/secret.h"
#include "common/strtol.h" // for strict_strtoll()
#include "common/TextTable.h"
#include "common/Thread.h"
#include "include/ceph_assert.h"
#include "include/stringify.h"
#include "include/krbd.h"
#include "mon/MonMap.h"

#include <blkid/blkid.h>
#include <boost/algorithm/string/predicate.hpp>
#include <boost/tokenizer.hpp>
#include <libudev.h>

// 监听套接字按字节申请 1 MiB 接收缓冲，映射和解除映射共用此值。
static const int UDEV_BUF_SIZE = 1 << 20;  /* doubled to 2M (SO_RCVBUFFORCE) */
// 在总线设备编号前拼接此前缀，得到待核对的整盘路径。
static const char DEVNODE_PREFIX[] = "/dev/rbd";
// 内核用短横线表示镜像头，调用者则可传空快照名。
static const char SNAP_HEAD_NAME[] = "-";

// 为三类独占句柄绑定各自的 unref，提前返回时也能释放所持引用。
#define DEFINE_UDEV_UPTR(what)                           \
struct udev_##what##_deleter {                           \
  void operator()(udev_##what *p) {                      \
    udev_##what##_unref(p);                              \
  }                                                      \
};                                                       \
using udev_##what##_uptr =                               \
    std::unique_ptr<udev_##what, udev_##what##_deleter>;

DEFINE_UDEV_UPTR(monitor)  /* udev_monitor_uptr */
DEFINE_UDEV_UPTR(enumerate)  /* udev_enumerate_uptr */
DEFINE_UDEV_UPTR(device)  /* udev_device_uptr */

using std::string;

// 一次创建的上下文可供查询、映射和解除映射复用。
struct krbd_ctx {
  // 借用调用者的配置上下文，构造内核请求时从中读取集群地址和客户端身份。
  CephContext *cct;
  // 持有 udev 上下文引用，供设备枚举和事件监听使用。
  struct udev *udev;
  // 保存创建时的标志，决定事件来源和设备忙时是否等待 udev。
  uint32_t flags;  /* KRBD_CTX_F_* */
};

// 用四个名称标识映射目标，同一目标可以对应多个内核设备编号。
struct krbd_spec {
  // 池名同时用于内核请求的位置参数和总线属性匹配。
  std::string pool_name;
  // 空串表示默认命名空间，查询时还需兼容没有 pool_ns 属性的内核。
  std::string nspace_name;
  // 镜像名只在指定池和命名空间内匹配。
  std::string image_name;
  // 保存内核形式的快照名，使镜像头也能直接与 current_snap 比较。
  std::string snap_name;

  // 复制调用者传入的字符串，并将空快照名统一为镜像头标记。
  krbd_spec(const char *pool_name, const char *nspace_name,
            const char *image_name, const char *snap_name)
      : pool_name(pool_name),
        nspace_name(nspace_name),
        image_name(image_name),
        snap_name(*snap_name ? snap_name : SNAP_HEAD_NAME) { }

  // 四项都相同才接受该总线事件，避免把同名快照或其他命名空间的镜像配错。
  bool operator==(const krbd_spec& rhs) const {
    return pool_name == rhs.pool_name &&
           nspace_name == rhs.nspace_name &&
           image_name == rhs.image_name &&
           snap_name == rhs.snap_name;
  }
};

// 输出便于用户辨认的镜像规格，省略默认命名空间和镜像头标记。
static std::ostream& operator<<(std::ostream& os, const krbd_spec& spec)
{
  os << spec.pool_name << "/";
  if (!spec.nspace_name.empty())
    os << spec.nspace_name << "/";
  os << spec.image_name;
  if (spec.snap_name != SNAP_HEAD_NAME)
    os << "@" << spec.snap_name;
  return os;
}

// 从总线设备读取映射身份，供新增事件与请求逐项比对。
static std::optional<krbd_spec> spec_from_dev(udev_device *dev)
{
  // 这些属性指针借自设备，返回前由规格对象复制字符串。
  const char *pool_name = udev_device_get_sysattr_value(dev, "pool");
  const char *nspace_name = udev_device_get_sysattr_value(dev, "pool_ns");
  const char *image_name = udev_device_get_sysattr_value(dev, "name");
  const char *snap_name = udev_device_get_sysattr_value(dev, "current_snap");

  // 缺少任一必需属性就无法确认目标，不能把缺失的快照属性当作镜像头。
  if (!pool_name || !image_name || !snap_name)
    return std::nullopt;

  // 旧内核未提供 pool_ns 时按默认命名空间解释。
  return std::make_optional<krbd_spec>(
      pool_name, nspace_name ?: "", image_name, snap_name);
}

// 枚举项给出 sysfs 路径，按路径另取一个可独立释放的设备引用。
static udev_device_uptr dev_from_list_entry(udev *udev, udev_list_entry *l)
{
  return udev_device_uptr(
      udev_device_new_from_syspath(udev, udev_list_entry_get_name(l)));
}

// 用总线设备的 sysname 推导块设备路径，此时尚未验证节点可见。
static std::string get_devnode(udev_device *dev)
{
  std::string devnode = DEVNODE_PREFIX;
  devnode += udev_device_get_sysname(dev);
  return devnode;
}

// 将一条映射或解除映射命令写入内核，设备事件由调用线程另行确认。
static int sysfs_write_rbd(const char *which, const string& buf)
{
  const string s = string("/sys/bus/rbd/") + which;
  const string t = s + "_single_major";
  int fd;
  int r;

  /*
   * 'add' and 'add_single_major' interfaces are identical, but if rbd
   * kernel module is new enough and is configured to use single-major
   * scheme, 'add' is disabled in order to prevent old userspace from
   * doing weird things at unmap time.
   *
   * Same goes for 'remove' vs 'remove_single_major'.
   */
  // 优先打开支持单主设备号方案的接口，避免误用已禁用的旧入口。
  fd = open(t.c_str(), O_WRONLY);
  if (fd < 0) {
    // 只有入口不存在才尝试旧路径，权限等错误直接保留。
    if (errno == ENOENT) {
      fd = open(s.c_str(), O_WRONLY);
      if (fd < 0)
        return -errno;
    } else {
      return -errno;
    }
  }

  // 只写命令正文的字节，不把字符串末尾的空字符交给内核。
  r = safe_write(fd, buf.c_str(), buf.size());

  // 写入失败也关闭描述符，返回值保留写操作的结果。
  close(fd);
  return r;
}

// 向总线提交包含集群地址、选项和镜像规格的新增请求。
static int sysfs_write_rbd_add(const string& buf)
{
  return sysfs_write_rbd("add", buf);
}

// 按内核映射编号和可选参数请求移除设备。
static int sysfs_write_rbd_remove(const string& buf)
{
  return sysfs_write_rbd("remove", buf);
}

// 以模块参数是否存在判断能否读取次设备号，无需检查参数当前是否开启。
static int have_minor_attr(void)
{
  /*
   * 'minor' attribute was added as part of single_major merge, which
   * exposed the 'single_major' parameter.  'minor' is always present,
   * regardless of whether single-major scheme is turned on or not.
   *
   * (Something like ver >= KERNEL_VERSION(3, 14, 0) is a no-go because
   * this has to work with rbd.ko backported to various kernels.)
   */
  return access("/sys/module/rbd/parameters/single_major", F_OK) == 0;
}

// 按内核 add 接口的字段顺序组装请求，全部成功后才交付缓冲区。
static int build_map_buf(CephContext *cct, const krbd_spec& spec,
                         const string& options, string *pbuf)
{
  // 默认筛选 msgr2 地址，另记调用者是否显式选择了模式。
  bool msgr2 = true;
  bool ms_mode_specified = false;
  std::ostringstream oss;
  int r;

  boost::char_separator<char> sep(",");
  boost::tokenizer<boost::char_separator<char>> tok(options, sep);
  // 逐个检查逗号分隔的选项，若模式重复，最后一项决定地址筛选。
  for (const auto& t : tok) {
    if (boost::starts_with(t, "ms_mode=")) {
      /* msgr2 unless ms_mode=legacy */
      // 跳过八字符前缀后，只有与 legacy 完全相等时比较结果才为零。
      msgr2 = t.compare(8, t.npos, "legacy");
      ms_mode_specified = true;
    }
  }

  MonMap monmap;
  // 从上下文建立初始监视器地址表，失败时停止组装请求。
  r = monmap.build_initial(cct, false, std::cerr);
  if (r < 0)
    return r;

  /*
   * If msgr2, filter TYPE_MSGR2 addresses.  Otherwise, filter
   * TYPE_LEGACY addresses.
   */
  // 遍历每个监视器公布的全部地址，同一监视器可同时提供两种协议。
  for (const auto& p : monmap.mon_info) {
    for (const auto& a : p.second.public_addrs.v) {
      // 只保留所选协议的套接字地址，以逗号分隔供内核解析。
      if ((msgr2 && a.is_msgr2()) || (!msgr2 && a.is_legacy())) {
        if (oss.tellp() > 0) {
          oss << ",";
        }
        oss << a.get_sockaddr();
      }
    }
  }

  // 没有匹配的监视器地址就返回 -ENOENT，不自动改用另一种协议。
  if (oss.tellp() == 0) {
    std::cerr << "rbd: failed to get mon address (possible ms_mode mismatch)" << std::endl;
    return -ENOENT;
  }

  // 地址列表后的空格开始选项字段，客户端名称只传身份中的标识部分。
  oss << " name=" << cct->_conf->name.get_id();

  KeyRing keyring;
  auto auth_client_required =
    cct->_conf.get_val<std::string>("auth_client_required");
  // 显式关闭认证时跳过用户态密钥环加载，后面仍可查找内核已有密钥。
  if (auth_client_required != "none") {
    std::ostringstream err;
    // 按当前客户端配置读取密钥，并保留失败原因供上层定位。
    r = keyring.from_ceph_context(cct, &err);
    auto keyfile = cct->_conf.get_val<std::string>("keyfile");
    auto key = cct->_conf.get_val<std::string>("key");
    // 未指定密钥文件和密钥值时容许查找落空，显式配置的读取错误仍需返回。
    if (r == -ENOENT && keyfile.empty() && key.empty())
      r = 0;
    if (r < 0) {
      std::cerr << "rbd: failed to lookup key: " << err.view() << std::endl;
      return r;
    }
  }

  CryptoKey secret;
  // 内核按带 client 前缀的名称查找密钥，区别于上面的 name 选项。
  string key_name = string("client.") + cct->_conf->name.get_id();
  // 仅取当前实体的密钥，避免把密钥环中其他身份带入请求。
  if (keyring.get_secret(cct->_conf->name, secret)) {
    string secret_str;
    // 先编码为内核密钥辅助接口接收的文本形式。
    secret.encode_base64(secret_str);

    // 尝试把密钥交给内核，使映射选项只需引用密钥名。
    r = set_kernel_secret(secret_str.c_str(), key_name.c_str());
    if (r >= 0) {
      // 零长度只触发警告，仍按已注册的名称组装选项。
      if (r == 0)
        std::cerr << "rbd: warning: secret has length 0" << std::endl;
      oss << ",key=" << key_name;
    // 仅在内核缺少相应支持时改为随请求传入密钥内容。
    } else if (r == -ENODEV || r == -ENOSYS) {
      // running against older kernel; fall back to secret= in options
      oss << ",secret=" << secret_str;
    } else {
      // 其他注册错误终止映射，不再尝试通过 secret 选项传递密钥。
      std::cerr << "rbd: failed to add secret '" << key_name << "' to kernel"
           << std::endl;
      return r;
    }
  // 用户态未取到密钥时，允许复用内核中已有的同名密钥。
  } else if (is_kernel_secret(key_name.c_str())) {
    oss << ",key=" << key_name;
  }

  // 将调用者的非空选项原样接到身份选项之后。
  if (!options.empty())
    oss << "," << options;

  /* setting default messenger: msgr2 in prefer-crc mode */
  // 只有未指定模式时才补齐与默认地址筛选相配的信使选项。
  if (!ms_mode_specified) {
    oss << ",ms_mode=prefer-crc";
  }

  // 非默认命名空间放入选项字段，不占用镜像名的位置。
  if (!spec.nspace_name.empty())
    oss << ",_pool_ns=" << spec.nspace_name;

  // 最后三个空格分隔的参数依次指定池、镜像和快照，镜像头也要占位。
  oss << " " << spec.pool_name << " " << spec.image_name << " "
      << spec.snap_name;

  // 此处只交付命令文本，尚未写入总线。
  *pbuf = oss.str();
  return 0;
}

// 合并工作线程的写入结果和设备事件结果，布尔值单独表示内核操作是否成功。
/*
 * Return:
 *   <kernel error, false> - didn't map
 *   <0 or udev error, true> - mapped
 */
template <typename F>
static std::pair<int, bool> wait_for_mapping(int sysfs_r_fd, udev_monitor *mon,
                                             F udev_device_handler)
{
  struct pollfd fds[2];
  // 两路各用 INT_MAX 表示尚无结果，允许任意一路先完成。
  int sysfs_r = INT_MAX, udev_r = INT_MAX;
  int r;

  // 管道只传一个整数，监听套接字则可能收到多条无关设备事件。
  fds[0].fd = sysfs_r_fd;
  fds[0].events = POLLIN;
  fds[1].fd = udev_monitor_get_fd(mon);
  fds[1].events = POLLIN;

  for (;;) {
    // 无限期等待仍启用的描述符，轮询失败会中止进程。
    if (poll(fds, 2, -1) < 0) {
      ceph_abort_msgf("poll failed: %d", -errno);
    }

    // 同轮两端都就绪时先看内核结果，写入失败无需再等事件。
    if (fds[0].revents) {
      // 完整读取工作线程写回的状态码，管道读错无法判定内核状态。
      r = safe_read_exact(sysfs_r_fd, &sysfs_r, sizeof(sysfs_r));
      if (r < 0) {
        ceph_abort_msgf("safe_read_exact failed: %d", r);
      }
      // 即使先前已匹配事件，也以本次 sysfs 写入失败为准。
      if (sysfs_r < 0) {
        return std::make_pair(sysfs_r, false);
      }
      // 事件侧已有结论时保留其错误码，同时告知调用者内核已成功。
      if (udev_r != INT_MAX) {
        ceph_assert(!sysfs_r);
        return std::make_pair(udev_r, true);
      }
      // 管道结果只消费一次，后续轮询专等设备通知。
      fds[0].fd = -1;
    }

    if (fds[1].revents) {
      // 每轮尽量取完已到达的事件，让处理器跨事件保留匹配进度。
      for (;;) {
        udev_device_uptr dev(udev_monitor_receive_device(mon));
        if (!dev) {
          // 中断或暂时无数据时回到轮询，其他接收错误才结束事件侧等待。
          if (errno != EINTR && errno != EAGAIN) {
            udev_r = -errno;
            // 若写入已经成功，接收错误只影响确认结果。
            if (sysfs_r != INT_MAX) {
              ceph_assert(!sysfs_r);
              return std::make_pair(udev_r, true);
            }
            // 否则停用监听描述符，等管道判明内核是否已改变映射。
            fds[1].fd = -1;
          }
          break;
        }
        // 将本条设备引用交给处理器，未凑齐目标事件就继续接收。
        if (udev_device_handler(std::move(dev))) {
          udev_r = 0;
          // 已知写入成功时，两路至此都满足完成条件。
          if (sysfs_r != INT_MAX) {
            ceph_assert(!sysfs_r);
            return std::make_pair(udev_r, true);
          }
          // 事件先到时停止收取后续通知，仍须等工作线程报告结果。
          fds[1].fd = -1;
          break;
        }
      }
    }
  }
}

// 将携带镜像身份的总线事件与携带设备号的整盘事件配成一对。
class UdevMapHandler {
public:
  // 借用本次等待期间有效的目标规格和三个输出位置。
  UdevMapHandler(const krbd_spec *spec, std::string *pdevnode,
                 std::string *majnum, std::string *minnum) :
      m_spec(spec), m_pdevnode(pdevnode), m_majnum(majnum), m_minnum(minnum) {}

  /*
   * Catch /sys/devices/rbd/<id>/ and wait for the corresponding
   * block device to show up.  This is necessary because rbd devices
   * and block devices aren't linked together in our sysfs layout.
   *
   * Note that our "block" event can come before the "rbd" event, so
   * all potential "block" events are gathered in m_block_devs before
   * m_bus_dev is caught.
   */
  // 只有两类新增事件指向同一路径时才通知等待循环结束事件收集。
  bool operator()(udev_device_uptr dev) {
    // 变更和移除事件不能证明新映射已出现。
    if (strcmp(udev_device_get_action(dev.get()), "add")) {
      return false;
    }
    if (!strcmp(udev_device_get_subsystem(dev.get()), "rbd")) {
      // 只保留首个匹配的总线设备，后续同规格事件不再替换它。
      if (!m_bus_dev) {
        // 从总线属性还原规格，属性不全或任一名称不同就继续等待。
        auto spec = spec_from_dev(dev.get());
        if (spec && *spec == *m_spec) {
          // 保留总线引用供设备号复核，并从编号推导预期路径。
          m_bus_dev = std::move(dev);
          m_devnode = get_devnode(m_bus_dev.get());
        }
      }
    } else if (!strcmp(udev_device_get_subsystem(dev.get()), "block")) {
      // 整盘事件可能先到，暂存所有带 RBD 节点前缀的候选引用。
      if (boost::starts_with(udev_device_get_devnode(dev.get()),
                             DEVNODE_PREFIX)) {
        m_block_devs.push_back(std::move(dev));
      }
    }

    // 已知目标路径后才能逐一排除先到的其他磁盘。
    if (m_bus_dev && !m_block_devs.empty()) {
      for (const auto& p : m_block_devs) {
        // 按完整路径匹配，避免将编号前缀相同的不同设备混为一盘。
        if (udev_device_get_devnode(p.get()) == m_devnode) {
          // 将节点路径和事件中的十进制主次设备号交给调用者做最终核验。
          *m_pdevnode = std::move(m_devnode);
          *m_majnum = udev_device_get_property_value(p.get(), "MAJOR");
          *m_minnum = udev_device_get_property_value(p.get(), "MINOR");
          // 主设备号必须与总线一致，只有内核提供次设备号属性时才核对后者。
          ceph_assert(*m_majnum == udev_device_get_sysattr_value(
                          m_bus_dev.get(), "major"));
          ceph_assert(!have_minor_attr() ||
                      *m_minnum == udev_device_get_sysattr_value(
                          m_bus_dev.get(), "minor"));
          return true;
        }
      }
      // 目标路径已固定，本批未匹配的候选无需留到下一轮。
      m_block_devs.clear();
    }
    // 返回假让等待循环继续收取事件，已保存的总线设备仍然有效。
    return false;
  }

private:
  // 持有已匹配的总线设备，直到配对完成或等待退出。
  udev_device_uptr m_bus_dev;
  // 暂存尚待按路径筛选的整盘事件，内容仅为设备引用。
  std::vector<udev_device_uptr> m_block_devs;
  // 由总线编号推导的目标路径，配对后移交给输出字符串。
  std::string m_devnode;
  // 指向调用者提供的池、命名空间、镜像和快照组合。
  const krbd_spec *m_spec;
  // 接收配对成功的设备节点路径。
  std::string *m_pdevnode;
  // 接收整盘事件报告的主设备号文本。
  std::string *m_majnum;
  // 接收整盘事件报告的次设备号文本。
  std::string *m_minnum;
};

// 按上下文选择直接监听内核广播或等待 udev 转发的事件。
static const char *get_event_source(const krbd_ctx *ctx)
{
  // 禁用 udev 仍需监听设备事件，只是无需等待用户态规则处理。
  if (ctx->flags & KRBD_CTX_F_NOUDEV) {
    /*
     * For block devices (unlike network interfaces, they don't
     * carry any namespace tags), the kernel broadcasts uevents
     * into all network namespaces that are owned by the initial
     * user namespace.  This restriction is new in 4.18: starting
     * with 2.6.35 and through 4.17 the kernel broadcast uevents
     * into all network namespaces, period.
     *
     * However, when invoked from a non-initial user namespace,
     * udev_monitor_receive_device() has always ignored both kernel
     * and udev uevents by virtue of requiring SCM_CREDENTIALS and
     * checking that ucred->uid == 0.  When UIDs and GIDs are sent to
     * a process in a user namespace, they are translated according
     * to that process's UID and GID mappings and, unless root in the
     * user namespace is mapped to the global root, that check fails.
     * Normally they show up as 65534(nobody) because the global root
     * is not mapped.
     */
    return "kernel";
  }

  /*
   * Like most netlink messages, udev uevents don't cross network
   * namespace boundaries and are therefore confined to the initial
   * network namespace.
   */
  return "udev";
}

// 先订阅新增事件，再并行提交映射，最后核对调用者能看到的块设备。
static int do_map(krbd_ctx *ctx, const krbd_spec& spec, const string& buf,
                  string *pname)
{
  std::string majnum, minnum;
  struct stat sb;
  bool mapped;
  int fds[2];
  int r;

  // 按上下文指定的来源创建本次专用监听器，创建失败时尚未提交映射。
  udev_monitor_uptr mon(udev_monitor_new_from_netlink(ctx->udev,
                                                      get_event_source(ctx)));
  if (!mon)
    return -ENOMEM;

  // 订阅总线事件以取得镜像规格，过滤器设置失败就直接返回。
  r = udev_monitor_filter_add_match_subsystem_devtype(mon.get(), "rbd",
                                                      nullptr);
  if (r < 0)
    return r;

  // 同时订阅整盘事件以取得节点和设备号，排除分区事件。
  r = udev_monitor_filter_add_match_subsystem_devtype(mon.get(), "block",
                                                      "disk");
  if (r < 0)
    return r;

  // 尝试扩大接收队列以容纳突发通知，失败仍使用现有缓冲区。
  r = udev_monitor_set_receive_buffer_size(mon.get(), UDEV_BUF_SIZE);
  if (r < 0) {
    std::cerr << "rbd: failed to set udev buffer size: " << cpp_strerror(r)
              << std::endl;
    /* not fatal */
  }

  // 必须在写入前开始接收，否则可能错过内核在写入返回前发出的通知。
  r = udev_monitor_enable_receiving(mon.get());
  if (r < 0)
    return r;

  // 用非阻塞管道把写入结果纳入同一次轮询，创建失败则不启动线程。
  if (pipe2(fds, O_NONBLOCK) < 0)
    return -errno;

  // 工作线程借用请求正文，调用线程在返回前负责等它退出。
  auto mapper = make_named_thread("mapper", [&buf, sysfs_r_fd = fds[1]]() {
    // 写入可能阻塞，调用线程可同时收取并匹配设备事件。
    int sysfs_r = sysfs_write_rbd_add(buf);
    // 向管道写端报告内核返回码，无法通知等待者时中止进程。
    int r = safe_write(sysfs_r_fd, &sysfs_r, sizeof(sysfs_r));
    if (r < 0) {
      ceph_abort_msgf("safe_write failed: %d", r);
    }
  });

  // 在当前线程收集路径和设备号，并独立记录内核是否已接受映射。
  std::tie(r, mapped) = wait_for_mapping(fds[0], mon.get(),
                                         UdevMapHandler(&spec, pname, &majnum,
                                                        &minnum));
  if (r < 0) {
    // 写入失败时没有成功的映射可供本次调用确认。
    if (!mapped) {
      std::cerr << "rbd: sysfs write failed" << std::endl;
    } else {
      // 内核已映射但事件接收失败，此处既不重新枚举也不撤销映射。
      std::cerr << "rbd: udev wait failed" << std::endl;
      /* TODO: fall back to enumeration */
    }
  }

  // 成败两条路径都先回收工作线程，再关闭管道两端。
  mapper.join();
  close(fds[0]);
  close(fds[1]);

  // 任一路报错都不再使用可能尚未填全的设备信息。
  if (r < 0)
    return r;

  /*
   * Make sure our device node is there.  This is intended to help
   * diagnose environments where "rbd map" is run from a container with
   * a private /dev and some external mechanism (e.g. udev) is used to
   * add the device to the container asynchronously, possibly seconds
   * after "rbd map" successfully exits.  These setups are very fragile
   * and in some cases can even lead to data loss, depending on higher
   * level logic and orchestration layers involved.
   */
  ceph_assert(mapped);
  // 即使已收到事件，当前进程也可能看不到对应块节点，此时映射仍保留。
  if (stat(pname->c_str(), &sb) < 0 || !S_ISBLK(sb.st_mode)) {
    std::cerr << "rbd: mapping succeeded but " << *pname
              << " is not accessible, is host /dev mounted?" << std::endl;
    return -EINVAL;
  }
  // 对照事件中的主次设备号，防止把同一路径下的其他设备交给调用者。
  if (stringify(major(sb.st_rdev)) != majnum ||
      stringify(minor(sb.st_rdev)) != minnum) {
    std::cerr << "rbd: mapping succeeded but " << *pname
              << " (" << major(sb.st_rdev) << ":" << minor(sb.st_rdev)
              << ") does not match expected " << majnum << ":" << minnum
              << std::endl;
    return -EINVAL;
  }

  return 0;
}

// 准备内核模块和客户端参数，再进入事件监听与映射流程。
static int map_image(struct krbd_ctx *ctx, const krbd_spec& spec,
                     const char *options, string *pname)
{
  string buf;
  int r;

  /*
   * Modprobe rbd kernel module.  If it supports single-major device
   * number allocation scheme, make sure it's turned on.
   *
   * Do this before calling build_map_buf() - it wants "ceph" key type
   * registered.
   */
  // 仅在无法访问 RBD 总线时尝试加载模块。
  if (access("/sys/bus/rbd", F_OK) != 0) {
    const char *module_options = NULL;
    // 模块声明支持单主设备号时才向加载器传入启用参数。
    if (module_has_param("rbd", "single_major"))
      module_options = "single_major=Y";

    // 加载失败只记录警告，后续操作仍可检验实际可用性。
    r = module_load("rbd", module_options);
    if (r) {
      std::cerr << "rbd: failed to load rbd kernel module (" << r << ")"
           << std::endl;
      /*
       * Ignore the error: modprobe failing doesn't necessarily prevent
       * from working.
       */
    }
  }

  // 模块加载尝试结束后再准备密钥和地址，组装失败不会发出新增命令。
  r = build_map_buf(ctx->cct, spec, options, &buf);
  if (r < 0)
    return r;

  // 把请求正文和预期规格一起传入，分别用于提交命令和识别事件。
  return do_map(ctx, spec, buf, pname);
}

// 用整盘设备号反查 remove 接口需要的总线编号。
static int devno_to_krbd_id(struct udev *udev, dev_t devno, string *pid)
{
  udev_enumerate_uptr enm;
  struct udev_list_entry *l;
  int r;

retry:
  // 每次重扫都更换枚举器，避免沿用上次失败留下的列表。
  enm.reset(udev_enumerate_new(udev));
  if (!enm)
    return -ENOMEM;

  // 只在 RBD 总线上查找，普通块设备条目不能直接提供映射编号。
  r = udev_enumerate_add_match_subsystem(enm.get(), "rbd");
  if (r < 0)
    return r;

  // 先用十进制主设备号筛选，旧内核可凭这一项区分整盘。
  r = udev_enumerate_add_match_sysattr(enm.get(), "major",
                                       stringify(major(devno)).c_str());
  if (r < 0)
    return r;

  // 内核提供次设备号时必须一并匹配，共用主设备号的映射才可区分。
  if (have_minor_attr()) {
    r = udev_enumerate_add_match_sysattr(enm.get(), "minor",
                                         stringify(minor(devno)).c_str());
    if (r < 0)
      return r;
  }

  // 过滤器全部设置成功后再扫描，避免用不完整的条件选择设备。
  r = udev_enumerate_scan_devices(enm.get());
  if (r < 0) {
    // 扫描期间设备消失可能导致这两类错误，重建枚举器重扫且此处不限次数。
    if (r == -ENOENT || r == -ENODEV) {
      std::cerr << "rbd: udev enumerate failed, retrying" << std::endl;
      goto retry;
    }
    return r;
  }

  // 扫描成功但列表为空时交给外层决定是否延时重查。
  l = udev_enumerate_get_list_entry(enm.get());
  if (!l)
    return -ENOENT;

  /* make sure there is only one match */
  // 单个整盘设备号应只对应一条总线记录，多条命中会触发断言。
  ceph_assert(!udev_list_entry_get_next(l));

  // 由唯一条目取得设备引用，创建失败按内存不足返回。
  auto dev = dev_from_list_entry(udev, l);
  if (!dev)
    return -ENOMEM;

  // 复制总线编号供删除命令使用，它与块设备的次设备号用途不同。
  *pid = udev_device_get_sysname(dev.get());
  return 0;
}

// 将名称中的通配符转为字面匹配，避免枚举到名称相似的其他映射。
// wrap any of * ? [ between square brackets
static std::string escape_glob(const std::string& s)
{
  std::regex glob_meta("([*?[])");
  return std::regex_replace(s, glob_meta, "[$1]");
}

// 根据内核命名空间属性的可用性构造一组精确的总线筛选条件。
static int __enumerate_devices(struct udev *udev, const krbd_spec& spec,
                               bool match_nspace, udev_enumerate_uptr *penm)
{
  udev_enumerate_uptr enm;
  int r;

retry:
  // 重试时丢弃原枚举状态，重新安装全部条件。
  enm.reset(udev_enumerate_new(udev));
  if (!enm)
    return -ENOMEM;

  // 将查找限定在提供镜像属性的 RBD 总线。
  r = udev_enumerate_add_match_subsystem(enm.get(), "rbd");
  if (r < 0)
    return r;

  // 同名镜像可存在于不同池，先限定池名。
  r = udev_enumerate_add_match_sysattr(enm.get(), "pool",
                                       escape_glob(spec.pool_name).c_str());
  if (r < 0)
    return r;

  // 正常查询连空命名空间也按属性值匹配。
  if (match_nspace) {
    r = udev_enumerate_add_match_sysattr(enm.get(), "pool_ns",
                                         escape_glob(spec.nspace_name).c_str());
  } else {
    /*
     * Match _only_ devices that don't have pool_ns attribute.
     * If the kernel supports namespaces, the result will be empty.
     */
    // 兼容查询只接纳缺少该属性的设备，不能放宽成任意命名空间。
    r = udev_enumerate_add_nomatch_sysattr(enm.get(), "pool_ns", nullptr);
  }
  // 命名空间条件设置失败就终止，避免返回范围过宽的结果。
  if (r < 0)
    return r;

  // 按字面镜像名过滤，名称中的星号不能扩大匹配范围。
  r = udev_enumerate_add_match_sysattr(enm.get(), "name",
                                       escape_glob(spec.image_name).c_str());
  if (r < 0)
    return r;

  // 还需限定当前快照，镜像头使用已归一化的短横线。
  r = udev_enumerate_add_match_sysattr(enm.get(), "current_snap",
                                       escape_glob(spec.snap_name).c_str());
  if (r < 0)
    return r;

  // 执行组合筛选，扫描错误与成功但无匹配项分别处理。
  r = udev_enumerate_scan_devices(enm.get());
  if (r < 0) {
    // 仅对扫描返回的条目或设备消失错误从头重试，其他错误原样上交。
    if (r == -ENOENT || r == -ENODEV) {
      std::cerr << "rbd: udev enumerate failed, retrying" << std::endl;
      goto retry;
    }
    return r;
  }

  // 把枚举器连同可能为空的列表移交给调用者，保持条目有效。
  *penm = std::move(enm);
  return 0;
}

// 统一查询新旧内核中的映射，显式命名空间不能退回默认空间。
static int enumerate_devices(struct udev *udev, const krbd_spec& spec,
                             udev_enumerate_uptr *penm)
{
  udev_enumerate_uptr enm;
  int r;

  // 先按完整规格查找，扫描失败直接返回，不触发兼容查询。
  r = __enumerate_devices(udev, spec, true, &enm);
  if (r < 0)
    return r;

  /*
   * If no namespace is set, try again with match_nspace=false to
   * handle older kernels.  On a newer kernel the result will remain
   * the same (i.e. empty).
   */
  // 只有默认命名空间且首轮没有结果时才补查不带属性的旧设备。
  if (!udev_enumerate_get_list_entry(enm.get()) && spec.nspace_name.empty()) {
    r = __enumerate_devices(udev, spec, false, &enm);
    if (r < 0)
      return r;
  }

  // 输出最后一次成功扫描的枚举器，由调用者解释空列表。
  *penm = std::move(enm);
  return 0;
}

// 为按名称解除映射选取一台设备，同时取得事件匹配和命令提交所需的编号。
static int spec_to_devno_and_krbd_id(struct udev *udev, const krbd_spec& spec,
                                     dev_t *pdevno, string *pid)
{
  udev_enumerate_uptr enm;
  struct udev_list_entry *l;
  // 旧内核缺少次设备号属性时以零表示整盘。
  unsigned int maj, min = 0;
  string err;
  int r;

  // 复用带命名空间兼容处理的查询，枚举失败时不构造删除命令。
  r = enumerate_devices(udev, spec, &enm);
  if (r < 0)
    return r;

  // 只取第一个匹配项，空列表以未找到交给外层重查。
  l = udev_enumerate_get_list_entry(enm.get());
  if (!l)
    return -ENOENT;

  // 从同一条总线记录读取设备号和编号，避免混用重复映射的信息。
  auto dev = dev_from_list_entry(udev, l);
  if (!dev)
    return -ENOMEM;

  // 按十进制解析主设备号，解析失败返回参数错误而不继续移除。
  maj = strict_strtoll(udev_device_get_sysattr_value(dev.get(), "major"), 10,
                       &err);
  if (!err.empty()) {
    std::cerr << "rbd: couldn't parse major: " << err << std::endl;
    return -EINVAL;
  }
  // 支持次设备号属性时必须成功解析它，不能因解析失败而沿用零值。
  if (have_minor_attr()) {
    min = strict_strtoll(udev_device_get_sysattr_value(dev.get(), "minor"), 10,
                         &err);
    if (!err.empty()) {
      std::cerr << "rbd: couldn't parse minor: " << err << std::endl;
      return -EINVAL;
    }
  }

  /*
   * If an image is mapped more than once don't bother trying to unmap
   * all devices - let users run unmap the same number of times they
   * ran map.
   */
  // 还有同规格映射时仅告知本次选择的路径，其余设备保持映射。
  if (udev_list_entry_get_next(l))
    std::cerr << "rbd: " << spec << ": mapped more than once, unmapping "
         << get_devnode(dev.get()) << " only" << std::endl;

  // 组合主次设备号供移除事件匹配，另取总线编号作为命令首字段。
  *pdevno = makedev(maj, min);
  *pid = udev_device_get_sysname(dev.get());
  return 0;
}

// 在总线编号后按需添加一个空格和解除映射选项，空选项不占位。
static void append_unmap_options(std::string *buf, const char *options)
{
  if (strcmp(options, "") != 0) {
    *buf += " ";
    *buf += options;
  }
}

// 解除映射前已知整盘设备号，单条匹配的移除事件即可完成事件侧确认。
class UdevUnmapHandler {
public:
  // 按值保存移除前取得的设备号，之后无需再访问已消失的总线属性。
  UdevUnmapHandler(dev_t devno) : m_devno(devno) {}

  // 忽略变更等其他动作，并排除同时移除的其他磁盘。
  bool operator()(udev_device_uptr dev) {
    if (strcmp(udev_device_get_action(dev.get()), "remove")) {
      return false;
    }
    return udev_device_get_devnum(dev.get()) == m_devno;
  }

private:
  // 保存用于比对整盘移除事件的主次设备号组合。
  dev_t m_devno;
};

// 并行等待删除命令和整盘移除事件，内核成功后接收错误只作警告。
static int do_unmap(krbd_ctx *ctx, dev_t devno, const string& buf)
{
  bool unmapped;
  int fds[2];
  int r;

  // 在发出删除请求前建立监听，创建失败时映射尚未改变。
  udev_monitor_uptr mon(udev_monitor_new_from_netlink(ctx->udev,
                                                      get_event_source(ctx)));
  if (!mon)
    return -ENOMEM;

  // 已有整盘设备号，只需订阅磁盘事件，无需再次匹配总线规格。
  r = udev_monitor_filter_add_match_subsystem_devtype(mon.get(), "block",
                                                      "disk");
  if (r < 0)
    return r;

  // 缓冲区扩容失败仍可继续使用原队列接收移除事件。
  r = udev_monitor_set_receive_buffer_size(mon.get(), UDEV_BUF_SIZE);
  if (r < 0) {
    std::cerr << "rbd: failed to set udev buffer size: " << cpp_strerror(r)
              << std::endl;
    /* not fatal */
  }

  // 启用监听失败就停止，避免提交无法同时跟踪的删除命令。
  r = udev_monitor_enable_receiving(mon.get());
  if (r < 0)
    return r;

  // 为最终一次删除结果创建非阻塞管道，失败时尚未启动删除线程。
  if (pipe2(fds, O_NONBLOCK) < 0)
    return -errno;

  // 线程借用命令正文并复制标志，等待线程可在重试期间继续接收通知。
  auto unmapper = make_named_thread(
      "unmapper", [&buf, sysfs_r_fd = fds[1], flags = ctx->flags]() {
    /*
     * On final device close(), kernel sends a block change event, in
     * response to which udev apparently runs blkid on the device.  This
     * makes unmap fail with EBUSY, if issued right after final close().
     * Try to circumvent this with a retry before turning to udev.
     */
    // 首次尝试后只对设备忙再试至多两次，期间不向管道报告中间错误。
    for (int tries = 0; ; tries++) {
      // 每次按同一映射编号重新提交移除命令。
      int sysfs_r = sysfs_write_rbd_remove(buf);
      if (sysfs_r == -EBUSY && tries < 2) {
        // 第一次遇忙先等 250 毫秒，给短暂打开设备的进程留出关闭时间。
        if (!tries) {
          usleep(250 * 1000);
        // 第二次遇忙仅在使用 udev 时等待队列清空，否则直接做最后一次尝试。
        } else if (!(flags & KRBD_CTX_F_NOUDEV)) {
          /*
           * libudev does not provide the "wait until the queue is empty"
           * API or the sufficient amount of primitives to build it from.
           */
          // 此处的十秒只限制等待队列清空，命令报错也会继续重试移除。
          std::string err = run_cmd("udevadm", "settle", "--timeout", "10",
                                    (char *)NULL);
          if (!err.empty())
            std::cerr << "rbd: " << err << std::endl;
        }
      } else {
        // 成功、遇到其他错误或耗尽重试后只回传一次结果，通知失败则中止。
        int r = safe_write(sysfs_r_fd, &sysfs_r, sizeof(sysfs_r));
        if (r < 0) {
          ceph_abort_msgf("safe_write failed: %d", r);
        }
        break;
      }
    }
  });

  // 用移除前保存的设备号识别通知，同时等待线程的最终返回码。
  std::tie(r, unmapped) = wait_for_mapping(fds[0], mon.get(),
                                           UdevUnmapHandler(devno));
  if (r < 0) {
    // 内核删除失败时保留错误，不能仅凭事件认定解除成功。
    if (!unmapped) {
      std::cerr << "rbd: sysfs write failed" << std::endl;
    } else {
      std::cerr << "rbd: udev wait failed: " << cpp_strerror(r) << std::endl;
      // 内核删除已成功时忽略事件接收错误，调用者无需重复移除。
      r = 0;
    }
  }

  // 等删除线程退出后关闭两个描述符，再交付最终状态。
  unmapper.join();
  close(fds[0]);
  close(fds[1]);
  return r;
}

// 按设备路径解除映射，若传入分区则定位到所属整盘。
static int unmap_image(struct krbd_ctx *ctx, const char *devnode,
                       const char *options)
{
  struct stat sb;
  dev_t wholedevno = 0;
  std::string buf;
  int r;

  // 跟随路径取得块设备号，路径不可访问或类型不符都按无效参数返回。
  if (stat(devnode, &sb) < 0 || !S_ISBLK(sb.st_mode)) {
    std::cerr << "rbd: '" << devnode << "' is not a block device" << std::endl;
    return -EINVAL;
  }

  // 尝试把分区设备号换算为整盘设备号，以匹配总线和整盘移除事件。
  r = blkid_devno_to_wholedisk(sb.st_rdev, NULL, 0, &wholedevno);
  if (r < 0) {
    std::cerr << "rbd: couldn't compute wholedevno: " << cpp_strerror(r)
         << std::endl;
    /*
     * Ignore the error: we are given whole disks most of the time, and
     * if it turns out this is a partition we will fail later anyway.
     */
    // 换算失败仍按原设备号尝试查找，后续必须在 RBD 总线上命中。
    wholedevno = sb.st_rdev;
  }

  // 首次查找未命中时最多再查两次，此时尚未向内核提交删除。
  for (int tries = 0; ; tries++) {
    // 以整盘设备号查出总线编号，直接作为命令缓冲区的开头。
    r = devno_to_krbd_id(ctx->udev, wholedevno, &buf);
    // 仅未找到时延迟 250 毫秒再查，其他错误不走这条重试路径。
    if (r == -ENOENT && tries < 2) {
      usleep(250 * 1000);
    } else {
      if (r < 0) {
        // 用尽重查次数仍无匹配时按无效 RBD 设备返回，其余错误保留原码。
        if (r == -ENOENT) {
          std::cerr << "rbd: '" << devnode << "' is not an rbd device"
                    << std::endl;
          r = -EINVAL;
        }
        return r;
      }
      if (tries) {
        std::cerr << "rbd: udev enumerate missed a device, tries = " << tries
                  << std::endl;
      }
      break;
    }
  }

  // 在已确定的编号后追加选项，用同一整盘设备号等待移除通知。
  append_unmap_options(&buf, options);
  return do_unmap(ctx, wholedevno, buf);
}

// 按镜像规格解除一次映射，无需调用者提供本地节点路径。
static int unmap_image(struct krbd_ctx *ctx, const krbd_spec& spec,
                       const char *options)
{
  dev_t devno = 0;
  std::string buf;
  int r;

  // 每次重新枚举都同时取得目标设备号和总线编号。
  for (int tries = 0; ; tries++) {
    r = spec_to_devno_and_krbd_id(ctx->udev, spec, &devno, &buf);
    // 名称暂未命中时每隔 250 毫秒重查，最多追加两次。
    if (r == -ENOENT && tries < 2) {
      usleep(250 * 1000);
    } else {
      if (r < 0) {
        // 最终仍无映射时转换为参数错误，其他查找失败直接上交。
        if (r == -ENOENT) {
          std::cerr << "rbd: " << spec << ": not a mapped image or snapshot"
                    << std::endl;
          r = -EINVAL;
        }
        return r;
      }
      if (tries) {
        std::cerr << "rbd: udev enumerate missed a device, tries = " << tries
                  << std::endl;
      }
      break;
    }
  }

  // 只给选中的映射追加删除选项，事件处理器按其设备号确认结果。
  append_unmap_options(&buf, options);
  return do_unmap(ctx, devno, buf);
}

static bool dump_one_image(Formatter *f, TextTable *tbl,
                           struct udev_device *dev)
{
  auto spec = spec_from_dev(dev);
  std::string devnode = get_devnode(dev);
  const char *id = devnode.c_str() + sizeof(DEVNODE_PREFIX) - 1;

  if (!spec)
    return false;

  if (f) {
    f->open_object_section("device");
    f->dump_string("id", id);
    f->dump_string("pool", spec->pool_name);
    f->dump_string("namespace", spec->nspace_name);
    f->dump_string("name", spec->image_name);
    f->dump_string("snap", spec->snap_name);
    f->dump_string("device", devnode);
    f->close_section();
  } else {
    *tbl << id << spec->pool_name << spec->nspace_name << spec->image_name
         << spec->snap_name << devnode << TextTable::endrow;
  }

  return true;
}

static int do_dump(struct udev *udev, Formatter *f, TextTable *tbl)
{
  udev_enumerate_uptr enm;
  struct udev_list_entry *l = NULL;
  bool have_output = false;
  int r;

retry:
  enm.reset(udev_enumerate_new(udev));
  if (!enm)
    return -ENOMEM;

  r = udev_enumerate_add_match_subsystem(enm.get(), "rbd");
  if (r < 0)
    return r;

  r = udev_enumerate_scan_devices(enm.get());
  if (r < 0) {
    if (r == -ENOENT || r == -ENODEV) {
      std::cerr << "rbd: udev enumerate failed, retrying" << std::endl;
      goto retry;
    }
    return r;
  }

  udev_list_entry_foreach(l, udev_enumerate_get_list_entry(enm.get())) {
    auto dev = dev_from_list_entry(udev, l);
    if (dev) {
      have_output |= dump_one_image(f, tbl, dev.get());
    }
  }

  return have_output;
}

static int dump_images(struct krbd_ctx *ctx, Formatter *f)
{
  TextTable tbl;
  int r;

  if (f) {
    f->open_array_section("devices");
  } else {
    tbl.define_column("id", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("pool", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("namespace", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("image", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("snap", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("device", TextTable::LEFT, TextTable::LEFT);
  }

  r = do_dump(ctx->udev, f, &tbl);

  if (f) {
    f->close_section();
    f->flush(std::cout);
  } else {
    if (r > 0)
      std::cout << tbl;
  }

  return r;
}

// 查询是否至少有一条匹配的映射，返回值区分命中、未命中和枚举错误。
static int is_mapped_image(struct udev *udev, const krbd_spec& spec,
                           string *pname)
{
  udev_enumerate_uptr enm;
  struct udev_list_entry *l;
  int r;

  // 以完整规格查询总线，不能把扫描错误当成尚未映射。
  r = enumerate_devices(udev, spec, &enm);
  if (r < 0)
    return r;

  // 即使有多个映射也只报告首个设备的路径。
  l = udev_enumerate_get_list_entry(enm.get());
  if (l) {
    auto dev = dev_from_list_entry(udev, l);
    // 命中条目却无法取得设备对象时，调用者不会收到路径。
    if (!dev)
      return -ENOMEM;

    // 由总线编号推导节点名，查询路径不执行映射完成时的块设备校验。
    *pname = get_devnode(dev.get());
    return 1;
  }

  return 0;  /* not mapped */
}

// 为映射操作创建上下文，仅在初始化成功时写入调用者的输出指针。
extern "C" int krbd_create_from_context(rados_config_t cct, uint32_t flags,
                                        struct krbd_ctx **pctx)
{
  struct krbd_ctx *ctx = new struct krbd_ctx();

  // 保存外部配置指针而不增加引用，调用者需维持其有效期。
  ctx->cct = reinterpret_cast<CephContext *>(cct);
  // 单独取得 udev 引用，创建失败时释放尚未交付的上下文。
  ctx->udev = udev_new();
  if (!ctx->udev) {
    delete ctx;
    return -ENOMEM;
  }
  // 保留事件来源等选项供之后每次操作使用。
  ctx->flags = flags;

  *pctx = ctx;
  return 0;
}

// 释放用户态上下文，已建立的内核映射不随之解除。
extern "C" void krbd_destroy(struct krbd_ctx *ctx)
{
  // 允许调用者对空句柄执行清理。
  if (!ctx)
    return;

  // 归还创建时取得的 udev 引用，借用的配置仍由外部管理。
  udev_unref(ctx->udev);

  delete ctx;
}

// 请求内核建立块设备映射，成功时交付由调用者用 free 释放的节点路径。
extern "C" int krbd_map(struct krbd_ctx *ctx,
                        const char *pool_name,
                        const char *nspace_name,
                        const char *image_name,
                        const char *snap_name,
                        const char *options,
                        char **pdevnode)
{
  // 统一镜像头标记，使提交给内核的名称与稍后匹配事件的规格一致。
  krbd_spec spec(pool_name, nspace_name, image_name, snap_name);
  string name;
  char *devnode;
  int r;

  // 等待内核操作、事件配对和节点校验全部成功后再准备输出。
  r = map_image(ctx, spec, options, &name);
  if (r < 0)
    return r;

  // 复制路径使其独立于局部字符串，此处分配失败不会回滚已有映射。
  devnode = strdup(name.c_str());
  if (!devnode)
    return -ENOMEM;

  // 只在路径副本可用时转交所有权。
  *pdevnode = devnode;
  return r;
}

// 通过设备路径定位整盘，将删除选项传入按设备号查找的流程。
extern "C" int krbd_unmap(struct krbd_ctx *ctx, const char *devnode,
                          const char *options)
{
  return unmap_image(ctx, devnode, options);
}

// 通过四项名称选择一条映射，重复映射需分别解除。
extern "C" int krbd_unmap_by_spec(struct krbd_ctx *ctx,
                                  const char *pool_name,
                                  const char *nspace_name,
                                  const char *image_name,
                                  const char *snap_name,
                                  const char *options)
{
  // 复用映射时的快照名转换，空名称只匹配镜像头。
  krbd_spec spec(pool_name, nspace_name, image_name, snap_name);
  return unmap_image(ctx, spec, options);
}

int krbd_showmapped(struct krbd_ctx *ctx, Formatter *f)
{
  return dump_images(ctx, f);
}

// 查询当前映射，只有返回正值时调用者才取得需用 free 释放的路径。
extern "C" int krbd_is_mapped(struct krbd_ctx *ctx,
                              const char *pool_name,
                              const char *nspace_name,
                              const char *image_name,
                              const char *snap_name,
                              char **pdevnode)
{
  // 查询与新增使用相同的名称规则，结果不限制后续再次映射。
  krbd_spec spec(pool_name, nspace_name, image_name, snap_name);
  string name;
  char *devnode;
  int r;

  // 未命中或查询失败时直接返回，保持调用者的路径指针不变。
  r = is_mapped_image(ctx->udev, spec, &name);
  if (r <= 0)  /* error or not mapped */
    return r;

  // 命中后复制路径，分配失败以负错误码代替命中状态。
  devnode = strdup(name.c_str());
  if (!devnode)
    return -ENOMEM;

  // 交付路径并保留表示命中的正返回值。
  *pdevnode = devnode;
  return r;
}
