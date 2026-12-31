// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/common_init.h"
#include "common/debug.h"
#include "common/errno.h"

#include "Utils.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_cephfs_mirror
#undef dout_prefix
#define dout_prefix *_dout << "cephfs::mirror::Utils " << __func__

namespace cephfs {
namespace mirror {

// 为本地文件系统或远端对端建立各自的客户端配置和连接。
int connect(std::string_view client_name, std::string_view cluster_name,
            RadosRef *cluster, std::string_view mon_host, std::string_view cephx_key,
            std::vector<const char *> args) {
  dout(20) << ": connecting to cluster=" << cluster_name << ", client=" << client_name
           << ", mon_host=" << mon_host << dendl;

  // 用客户端实体类型准备初始化参数。
  CephInitParameters iparams(CEPH_ENTITY_TYPE_CLIENT);
  // 身份缺失或无法解析时立即拒绝，避免以默认身份连接。
  if (client_name.empty() || !iparams.name.from_str(client_name)) {
    derr << ": error initializing cluster handle for " << cluster_name << dendl;
    return -EINVAL;
  }

  // 独立创建库模式上下文，使各连接可使用不同的监视器和认证配置。
  CephContext *cct = common_preinit(iparams, CODE_ENVIRONMENT_LIBRARY,
                                    CINIT_FLAG_UNPRIVILEGED_DAEMON_DEFAULTS);
  // 未显式指定监视器时才用集群名选择配置。
  if (mon_host.empty()) {
    cct->_conf->cluster = cluster_name;
  }

  // 按当前上下文查找默认配置文件。
  int r = cct->_conf.parse_config_files(nullptr, nullptr, 0);
  // 允许缺少文件，其他读取错误直接返回，此分支未释放预初始化引用。
  if (r < 0 && r != -ENOENT) {
    derr << ": could not read ceph conf: " << ": " << cpp_strerror(r) << dendl;
    return r;
  }

  // 在解析调用方参数前先读取环境配置。
  cct->_conf.parse_env(cct->get_module_type());

  // 本地镜像会传入原始命令行，远端默认不传。
  if (!args.empty()) {
    // 在该连接自己的配置上解析参数副本。
    r = cct->_conf.parse_argv(args);
    // 参数错误时尚无 RADOS 客户端接管上下文。
    if (r < 0) {
      derr << ": could not parse command line args: " << cpp_strerror(r) << dendl;
      // 释放预初始化取得的引用并保留解析错误码。
      cct->put();
      return r;
    }
  }
  // 在参数处理后再次读取环境配置。
  cct->_conf.parse_env(cct->get_module_type());

  // 对端显式提供监视器地址时覆盖该连接的地址设置。
  if (!mon_host.empty()) {
    r = cct->_conf.set_val("mon_host", std::string(mon_host));
    // 地址配置失败就释放本地引用并终止连接流程。
    if (r < 0) {
      derr << "failed to set mon_host config: " << cpp_strerror(r) << dendl;
      cct->put();
      return r;
    }
  }
  // 只在提供密钥时覆盖认证配置，否则沿用已有来源。
  if (!cephx_key.empty()) {
    r = cct->_conf.set_val("key", std::string(cephx_key));
    // 设置失败时放弃该上下文，避免带错误凭据发起连接。
    if (r < 0) {
      derr << "failed to set key config: " << cpp_strerror(r) << dendl;
      cct->put();
      return r;
    }
  }

  dout(10) << ": using mon addr=" << cct->_conf.get_val<std::string>("mon_host") << dendl;

  // 输出句柄在连接前就已替换，非空本身不能说明连接成功。
  cluster->reset(new librados::Rados());

  // 把配置好的上下文交给新客户端持有。
  r = (*cluster)->init_with_context(cct);
  // 此处按初始化必须成功处理，失败会触发断言。
  ceph_assert(r == 0);
  // 客户端已持有上下文，释放创建方的引用。
  cct->put();

  // 配置就绪后才实际发起到目标集群的连接。
  r = (*cluster)->connect();
  // 失败时透传错误，输出参数仍持有已初始化的客户端。
  if (r < 0) {
    derr << ": error connecting to " << cluster_name << ": " << cpp_strerror(r)
         << dendl;
    return r;
  }

  dout(10) << ": connected to cluster=" << cluster_name << " using client="
           << client_name << dendl;

  return 0;
}

// 先按名称挂载，再按调用方要求核实实际文件系统身份。
int mount(RadosRef cluster, const Filesystem &filesystem, bool cross_check_fscid,
          MountRef *mount) {
  dout(20) << ": filesystem=" << filesystem << dendl;

  ceph_mount_info *cmi;
  // 从目标集群的上下文创建挂载句柄，沿用该连接的配置。
  int r = ceph_create_with_context(&cmi, reinterpret_cast<CephContext*>(cluster->cct()));
  // 创建失败时不写调用者的输出指针。
  if (r < 0) {
    derr << ": mount error: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 在初始化前将挂载用户设为零，集群认证仍取自连接上下文。
  r = ceph_conf_set(cmi, "client_mount_uid", "0");
  // 从这里到挂载失败的早退路径均未显式释放已创建的句柄。
  if (r < 0) {
    derr << ": mount error: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 将挂载组也设为零，与挂载用户配套。
  r = ceph_conf_set(cmi, "client_mount_gid", "0");
  // 组配置失败时不继续初始化客户端。
  if (r < 0) {
    derr << ": mount error: " << cpp_strerror(r) << dendl;
    return r;
  }

  // mount timeout applies for local and remote mounts.
  // 从镜像进程的全局配置取整秒超时值。
  auto mount_timeout = g_ceph_context->_conf.get_val<std::chrono::seconds>
    ("cephfs_mirror_mount_timeout").count();
  // 在挂载前把超时应用到此次使用的客户端。
  r = ceph_set_mount_timeout(cmi, mount_timeout);
  // 设置失败就返回，避免按其他超时值继续挂载。
  if (r < 0) {
    derr << ": mount error: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 完成客户端初始化后才能选择目标文件系统。
  r = ceph_init(cmi);
  // 初始化失败时原样返回库错误。
  if (r < 0) {
    derr << ": mount error: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 用名称选择目标，远端文件系统可以与本地名称不同。
  r = ceph_select_filesystem(cmi, filesystem.fs_name.c_str());
  // 选择失败时不回退到默认文件系统。
  if (r < 0) {
    derr << ": mount error: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 不指定子目录，让客户端按默认挂载根进入所选文件系统。
  r = ceph_mount(cmi, NULL);
  // 挂载失败时不读取文件系统编号。
  if (r < 0) {
    derr << ": mount error: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 从实际挂载结果取得编号，避免仅凭名称推断身份。
  auto fs_id = ceph_get_fs_cid(cmi);
  // 本地要求编号匹配，远端按名称选择且传入的零只是占位值。
  if (cross_check_fscid && fs_id != filesystem.fscid) {
    // this can happen in the most remotest possibility when a
    // filesystem is deleted and recreated with the same name.
    // since all this is driven asynchronously, we were able to
    // mount the recreated filesystem. so bubble up the error.
    // cleanup will eventually happen since a mirror disable event
    // would have been queued.
    derr << ": filesystem-id mismatch " << fs_id << " vs " << filesystem.fscid
         << dendl;
    // ignore errors, we are shutting down anyway.
    // 撤销已成功的挂载，保留编号不符的错误而忽略卸载结果。
    ceph_unmount(cmi);
    return -EINVAL;
  }

  dout(10) << ": mounted filesystem=" << filesystem << dendl;

  // 仅在所有检查通过后才把卸载和释放责任交给调用者。
  *mount = cmi;
  return 0;
}

// 使用客户端配置的快照目录名，不假定固定为 .snap。
std::string snapshot_dir_path(CephContext *cct, const std::string &dir_root) {
  return dir_root + "/" + cct->_conf->client_snapdir;
}

// 枚举快照时可复用已拼好的目录路径。
std::string snapshot_path(const std::string &snap_dir, const std::string &snap_name) {
  return snap_dir + "/" + snap_name;
}

// 从普通目录访问指定快照时补上中间的快照目录。
std::string snapshot_path(CephContext *cct, const std::string &dir_root,
                          const std::string &snap_name) {
  return snapshot_dir_path(cct, dir_root) + "/" + snap_name;
}

// 从持久化统计对象复制一个字段，不在源对象中补建缺失键。
bool get_json_value(const json_spirit::mObject& obj,
                    const std::string& key,
                    json_spirit::mValue *val) {
  auto it = obj.find(key);
  // 仅在命中时写输出，调用者仍需验证值的类型。
  if (it != obj.end()) {
    *val = it->second;
    return true;
  }
  return false;
}

// 读取上次同步快照的名称等文本字段。
bool get_json_string(const json_spirit::mObject& obj,
                     const std::string& key,
                     std::string *val) {
  json_spirit::mValue v;
  // 缺失时让调用方跳过该字段的恢复。
  if (!get_json_value(obj, key, &v)) {
    return false;
  }
  // 不把数值或其他类型强制转成快照名。
  if (v.type() != json_spirit::str_type) {
    derr << ": persisted sync stat key '" << key
         << "' has type " << v.type()
         << " (expected string); ignoring" << dendl;
    return false;
  }
  // 类型已核实，此时才替换输出字符串。
  *val = v.get_str();
  return true;
}

// 恢复快照编号、同步字节数或文件数等非负整数。
bool get_json_uint64(const json_spirit::mObject& obj,
                     const std::string& key,
                     uint64_t *val) {
  json_spirit::mValue v;
  // 字段缺失时保留原统计值。
  if (!get_json_value(obj, key, &v)) {
    return false;
  }
  // 即使浮点数看起来没有小数部分也不按整数读取。
  if (v.type() != json_spirit::int_type) {
    derr << ": persisted sync stat key '" << key
         << "' has type " << v.type()
         << " (expected int); ignoring" << dendl;
    return false;
  }
  // json_spirit reports signed and unsigned as int_type; get_uint64()
  // would cast a negative value to a huge uint64_t.
  // 只对有符号表示检查负值，保留完整的无符号取值范围。
  if (!v.is_uint64() && v.get_int64() < 0) {
    derr << ": persisted sync stat key '" << key
         << "' has negative value; ignoring" << dendl;
    return false;
  }
  // 校验通过后才执行无符号转换。
  *val = v.get_uint64();
  return true;
}

// 持久化耗时和时间戳可能以整数或小数形式写出。
bool get_json_real(const json_spirit::mObject& obj,
                   const std::string& key,
                   double *val) {
  json_spirit::mValue v;
  // 旧记录缺少该字段时允许继续读取其他统计。
  if (!get_json_value(obj, key, &v)) {
    return false;
  }
  // 拒绝非数值字段，不尝试解析数字字符串。
  if (v.type() != json_spirit::int_type &&
      v.type() != json_spirit::real_type) {
    derr << ": persisted sync stat key '" << key
         << "' has type " << v.type()
         << " (expected int or real); ignoring" << dendl;
    return false;
  }
  // 通过统一的实数接口取值，供调用者恢复时间统计。
  *val = v.get_real();
  return true;
}

} // namespace mirror
} // namespace cephfs
