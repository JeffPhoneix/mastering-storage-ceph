// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2009-2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <fcntl.h>
#include <iostream>
#include <string.h>
#include <string>

#include "include/Context.h"
#include "auth/Crypto.h"
#include "client/Client.h"
#include "client/Inode.h"
#include "librados/RadosClient.h"
#include "common/async/context_pool.h"
#include "common/ceph_argparse.h"
#include "common/common_init.h"
#include "common/Cond.h"
#include "common/config.h"
#include "common/version.h"
#include "mon/MonClient.h"
#include "include/str_list.h"
#include "include/stringify.h"
#include "include/object.h"
#include "log/Log.h"
#include "messages/MMonMap.h"
#include "msg/Messenger.h"
#include "include/ceph_assert.h"
#include "mds/MDSMap.h"

#include "include/cephfs/libcephfs.h"

// 新建挂载默认屏蔽其他用户的写权限，调用方可再按挂载修改。
#define DEFAULT_UMASK 002

using namespace std;

// 在 POSIX ACL 继承路径中，父目录没有默认 ACL 时可通过回调取得创建掩码。
static mode_t umask_cb(void *);
namespace {
// Set things up this way so we don't start up threads until mount and
// kill them off when the last mount goes away, but are tolerant to
// multiple mounts of overlapping duration.
// 为存活期重叠的挂载复用异步执行池，最后一个强引用释放后允许重新创建。
std::shared_ptr<ceph::async::io_context_pool> get_icp(CephContext* cct)
{
  // 互斥量保护全局弱引用的读取、替换以及新池首次启动。
  static std::mutex m;
  // 弱引用只用于发现现存的池，不会单独维持工作线程。
  static std::weak_ptr<ceph::async::io_context_pool> icwp;


  // 将检查和创建放在同一临界区，避免并发初始化各自启动一组线程。
  std::unique_lock l(m);

  // 尝试取得强引用，成功后即使其他挂载关闭也能继续使用该池。
  auto icp = icwp.lock();
  // 复用时沿用首次启动的线程数。
  if (icp)
    return icp;

  // 旧池已失效或尚无挂载时才分配新池。
  icp = std::make_shared<ceph::async::io_context_pool>();
  // 在锁内登记弱引用，其他初始化者要等启动完成才能取得它。
  icwp = icp;
  // 用本次创建者配置的线程数启动异步任务处理。
  icp->start(cct->_conf.get_val<std::uint64_t>("client_asio_thread_count"));
  return icp;
}
}

// C 接口用一个不透明句柄管理配置、客户端资源及独立的挂载状态。
struct ceph_mount_info
{
  // 每个挂载独立保存创建掩码，回调读取最新设置。
  mode_t umask = DEFAULT_UMASK;
  // 在通信组件销毁前持有共享执行池的强引用。
  std::shared_ptr<ceph::async::io_context_pool> icp;
public:
  // 先构造未初始化的句柄，允许调用方在连接前调整配置。
  explicit ceph_mount_info(CephContext *cct_)
    : default_perms(),
      mounted(false),
      inited(false),
      client(nullptr),
      monclient(nullptr),
      messenger(nullptr),
      cct(cct_)
  {
    // 借用外部上下文时增加引用，使句柄不依赖创建者继续持有它。
    if (cct_) {
      cct->get();
    }
  }

  // 析构时收回仍存活的挂载资源，最后归还上下文引用。
  ~ceph_mount_info()
  {
    try {
      // 即使只完成了部分初始化也走统一清理路径。
      shutdown();
      // 上下文要活到客户端和消息通道清理结束。
      if (cct) {
	cct->put();
	cct = nullptr;
      }
    }
    // 清理抛出的标准异常只记录，不从析构函数继续抛出。
    catch (const std::exception& e) {
      // we shouldn't get here, but if we do, we want to know about it.
      lderr(cct) << "ceph_mount_info::~ceph_mount_info: caught exception: "
	         << e.what() << dendl;
    }
    catch (...) {
      // ignore
    }
  }

  // 从监视器引导配置，再建立供后续挂载使用的长期客户端。
  int init()
  {
    int ret;

    // 共享上下文可能已有日志线程，只在尚未启动时启动。
    if (!cct->_log->is_started()) {
      cct->_log->start();
    }
    // 在构造两个阶段的 MonClient 前取得异步执行环境。
    icp = get_icp(cct);

    {
      // 临时客户端仅用于引导，离开作用域即释放。
      MonClient mc_bootstrap(cct, icp->get_io_context());
      // 先取得监视器映射和集群配置，再完成公共初始化。
      ret = mc_bootstrap.get_monmap_and_config();
      // 引导失败原样返回，句柄仍持有执行池引用。
      if (ret < 0)
	return ret;
    }

    // 让公共服务使用引导阶段取得的配置。
    common_init_finish(cct);

    //monmap
    // 长期监视器客户端与后续文件客户端共用执行环境。
    monclient = new MonClient(cct, icp->get_io_context());
    // 初始映射构建失败统一报告库定义的阶段错误。
    ret = -CEPHFS_ERROR_MON_MAP_BUILD; //defined in libcephfs.h;
    if (monclient->build_initial_monmap() < 0)
      goto fail;

    //network connection
    // 映射可用后创建独立的客户端消息通道。
    messenger = Messenger::create_client_messenger(cct, "client");

    //at last the client
    // 预置客户端创建错误，空指针分支会进入共同清理路径。
    ret = -CEPHFS_ERROR_NEW_CLIENT; //defined in libcephfs.h;
    // 独立客户端使用本句柄的通信对象和共享池中的执行上下文。
    client = new StandaloneClient(messenger, monclient, icp->get_io_context());
    if (!client)
      goto fail;

    // 消息通道启动失败时返回库错误码，尚不能初始化 Client。
    ret = -CEPHFS_ERROR_MESSENGER_START; //defined in libcephfs.h;
    if (messenger->start() != 0)
      goto fail;

    // 通道启动后再初始化客户端，失败时保留 Client 给出的错误。
    ret = client->init();
    if (ret)
      goto fail;

    {
      // 清零未使用的回调槽，只绑定本挂载的权限掩码查询。
      ceph_client_callback_args args = {};
      args.handle = this;
      args.umask_cb = umask_cb;
      // 在挂载前登记回调，Client 可通过 handle 找回本对象。
      client->ll_register_callbacks(&args);
    }

    // 初始化会重设默认身份，需保留的自定义身份应在初始化后、挂载前设置。
    default_perms = Client::pick_my_perms(cct);
    // 只有上述资源全部就绪才允许后续挂载跳过初始化。
    inited = true;
    return 0;

    fail:
    // 按已完成的阶段释放资源，保留句柄和上下文供再次尝试。
    shutdown();
    return ret;
  }

  // 记录下次挂载或会话回收时要订阅的文件系统。
  int select_filesystem(const std::string &fs_name_)
  {
    // 已挂载的命名空间不能通过改名切换。
    if (mounted) {
      return -EISCONN;
    }

    fs_name = fs_name_;
    return 0;
  }

  // 会话回收借用句柄保存的文件系统名。
  const std::string& get_filesystem(void)
  {
    return fs_name;
  }

  // 按需初始化并挂载指定子树，只有客户端确认成功才对外标记已挂载。
  int mount(const std::string &mount_root, const UserPerm& perms)
  {
    int ret;
    
    // 拒绝在同一句柄上重复挂载，避免覆盖当前根。
    if (mounted)
      return -EISCONN;

    // 允许调用方跳过显式 ceph_init，由这里补齐客户端资源。
    if (!inited) {
      ret = init();
      // 初始化失败时不再访问可能尚未创建的客户端。
      if (ret != 0) {
        return ret;
      }
    }

    // 传入所选文件系统和挂载身份，关闭额外的 MDS 可用性预检，仍需订阅映射并查询根。
    ret = client->mount(mount_root, perms, false, fs_name);
    // 挂载失败后撤销初始化，再次尝试将重新创建通信对象。
    if (ret) {
      shutdown();
      return ret;
    } else {
      // 根目录已由 Client 持有，此后路径接口才通过挂载检查。
      mounted = true;
      return 0;
    }
  }

  // 正常卸载会同时释放连接资源，保留句柄以便重新挂载。
  int unmount()
  {
    // 未挂载时报告未连接，不关闭仅初始化的客户端。
    if (!mounted)
      return -ENOTCONN;
    // 复用完整关闭流程，先卸载再拆除通信组件。
    shutdown();
    return 0;
  }
  // 中断现有连接后保留初始化状态，无挂载时直接成功。
  int abort_conn()
  {
    // 已挂载才需要强制卸载，重复中断不再调用客户端。
    if (mounted) {
      // 由客户端中断会话，随后禁止高层接口继续使用旧挂载。
      client->abort_conn();
      mounted = false;
    }
    return 0;
  }

  // 按状态位和实际分配的指针分层回收，兼容初始化中途失败。
  void shutdown()
  {
    // 正常卸载需要客户端和消息通道仍能处理在途请求。
    if (mounted) {
      client->unmount();
      mounted = false;
    }
    // 仅在 Client 初始化成功后调用其关闭流程。
    if (inited) {
      client->shutdown();
      inited = false;
    }
    // 即使初始化尚未完成，也可能已分配消息通道。
    if (messenger) {
      messenger->shutdown();
      // 等收发线程退出后才释放通道并清空成员。
      messenger->wait();
      delete messenger;
      messenger = nullptr;
    }
    // 释放长期监视器客户端，临时引导对象已在初始化时离开作用域。
    if (monclient) {
      delete monclient;
      monclient = nullptr;
    }
    // 仍有客户端对象时销毁它，置空后析构再次清理也不会重复删除。
    if (client) {
      delete client;
      client = nullptr;
    }
    // 最后归还本挂载的执行池引用，其他挂载仍可继续运行。
    icp.reset();
  }

  // 仅检查客户端资源是否就绪，远程命令可在挂载前使用。
  bool is_initialized() const
  {
    return inited;
  }

  // 路径和描述符接口以此状态判断能否使用挂载。
  bool is_mounted()
  {
    return mounted;
  }

  // 更新创建权限掩码，返回本次写入的新值。
  mode_t set_umask(mode_t umask)
  {
    this->umask = umask;
    return umask;
  }

  // 将消息通道的本地地址列表转换为独立字符串。
  std::string getaddrs()
  {
    CachedStackStringStream cos;
    *cos << messenger->get_myaddrs();
    return std::string(cos->strv());
  }

  // 按路径列表读取配置，解析失败时保留原错误码。
  int conf_read_file(const char *path_list)
  {
    int ret = cct->_conf.parse_config_files(path_list, nullptr, 0);
    // 解析出错时跳过本次变更通知。
    if (ret)
      return ret;
    // 先应用成功解析的选项，再报告解析期间记录的问题。
    cct->_conf.apply_changes(nullptr);
    cct->_conf.complain_about_parse_error(cct);
    return 0;
  }

  // 把 C 参数数组转换为配置解析器可消费的参数序列。
  int conf_parse_argv(int argc, const char **argv)
  {
    auto args = argv_to_vec(argc, argv);
    int ret = cct->_conf.parse_argv(args);
    // 参数解析失败直接返回，成功才通知配置观察者。
    if (ret)
	return ret;
    cct->_conf.apply_changes(nullptr);
    return 0;
  }

  // 按当前模块类型读取指定环境变量并应用变更。
  int conf_parse_env(const char *name)
  {
    auto& conf = cct->_conf;
    conf.parse_env(cct->get_module_type(), name);
    conf.apply_changes(nullptr);
    return 0;
  }

  // 写入单个配置项，通过校验后才发布变更。
  int conf_set(const char *option, const char *value)
  {
    int ret = cct->_conf.set_val(option, value);
    // 未接受的选项值不会触发本次配置通知。
    if (ret)
      return ret;
    cct->_conf.apply_changes(nullptr);
    return 0;
  }

  // 用局部指针适配配置接口，缓冲区容量按字节传入。
  int conf_get(const char *option, char *buf, size_t len)
  {
    char *tmp = buf;
    return cct->_conf.get_val(option, &tmp, len);
  }

  // 返回由挂载句柄管理的客户端，关闭后原指针失效。
  Client *get_client()
  {
    return client;
  }

  // 返回句柄内部的路径字符串，刷新或销毁句柄后不能继续依赖旧指针。
  const char *get_cwd(const UserPerm& perms)
  {
    // 如果当前目录已被删除，查询失败时保留上一次成功取得的路径。
    client->getcwd(cwd, perms);
    return cwd.c_str();
  }

  // 以指定身份切换客户端工作目录并保留切换结果。
  int chdir(const char *to, const UserPerm& perms)
  {
    int rc = client->chdir(to, perms);
    // 只在切换成功时刷新路径，避免失败操作覆盖原目录记录。
    if (rc == 0) {
      /* Current API requires "cwd" to be refreshed after every chdir so that
       * getcwd on an unlinked cwd will still return the old path. Note:
       * Client::getcwd now returns an error but leaves the "cwd" string
       * unmodified for this purpose. */
      client->getcwd(cwd, perms);
    }
    return rc;
  }

  // 借出配置上下文，此处不额外增加引用。
  CephContext *get_ceph_context() const {
    return cct;
  }

  // 高层路径操作默认使用该身份，低层接口可显式传入其他身份。
  UserPerm default_perms;
private:
  // 表示挂载已成功，中断连接也会清除此位。
  bool mounted;
  // 标记客户端初始化完成，可在没有挂载时保持为真。
  bool inited;
  // 持有该挂载的文件系统客户端，负责文件句柄和缓存。
  StandaloneClient *client;
  // 保存长期监视器连接所需的客户端。
  MonClient *monclient;
  // 文件客户端使用的消息通道，关闭时需等待收发结束。
  Messenger *messenger;
  // 引用计数上下文跨越卸载和重新挂载保留配置。
  CephContext *cct;
  // 保存最近一次取得的工作目录，为 C 字符串提供存储。
  std::string cwd;
  // 保存显式选择的文件系统名，空串交由客户端选择。
  std::string fs_name;
};

// 将注册时传入的句柄还原为挂载对象，读取本挂载当前掩码。
static mode_t umask_cb(void *handle)
{
  return ((struct ceph_mount_info *)handle)->umask;
}

// 按实际字节数导出二进制结果，调用方可只请求长度。
static void do_out_buffer(bufferlist& outbl, char **outbuf, size_t *outbuflen)
{
  // 未提供输出指针时跳过分配和复制。
  if (outbuf) {
    // 非空结果复制到调用方可单独释放的连续内存，空结果返回空指针。
    if (outbl.length() > 0) {
      *outbuf = (char *)malloc(outbl.length());
      memcpy(*outbuf, outbl.c_str(), outbl.length());
    } else {
      *outbuf = nullptr;
    }
  }
  // 长度与是否请求数据副本无关。
  if (outbuflen)
    *outbuflen = outbl.length();
}

// 按长度导出命令状态文本，副本不额外附加字符串终止符。
static void do_out_buffer(string& outbl, char **outbuf, size_t *outbuflen)
{
  // 仅在调用方需要文本时才建立独立副本。
  if (outbuf) {
    // 空文本用空指针表示，非空文本按原字节数分配。
    if (outbl.length() > 0) {
      *outbuf = (char *)malloc(outbl.length());
      memcpy(*outbuf, outbl.c_str(), outbl.length());
    } else {
      *outbuf = nullptr;
    }
  }
  // 可单独取得文本字节数供调用方解析。
  if (outbuflen)
    *outbuflen = outbl.length();
}

// 创建请求身份，补充组数组由调用方维持有效，分配失败返回空指针。
extern "C" UserPerm *ceph_userperm_new(uid_t uid, gid_t gid, int ngids,
				       gid_t *gidlist)
{
  return new (std::nothrow) UserPerm(uid, gid, ngids, gidlist);
}

// 释放身份对象，构造时借入的组数组仍归调用方。
extern "C" void ceph_userperm_destroy(UserPerm *perm)
{
  delete perm;
}

extern "C" const char *ceph_version(int *pmajor, int *pminor, int *ppatch)
{
  int major, minor, patch;
  const char *v = ceph_version_to_str();

  int n = sscanf(v, "%d.%d.%d", &major, &minor, &patch);
  if (pmajor)
    *pmajor = (n >= 1) ? major : 0;
  if (pminor)
    *pminor = (n >= 2) ? minor : 0;
  if (ppatch)
    *ppatch = (n >= 3) ? patch : 0;
  return PROJECT_VERSION;
}

// 复用已有上下文创建挂载句柄，此时尚未连接集群。
extern "C" int ceph_create_with_context(struct ceph_mount_info **cmount, CephContext *cct)
{
  *cmount = new struct ceph_mount_info(cct);
  return 0;
}

// 从 RADOS 句柄取出共享上下文，挂载初始化时仍会另建消息通道。
extern "C" int ceph_create_from_rados(struct ceph_mount_info **cmount,
    rados_t cluster)
{
  auto rados = (librados::RadosClient *) cluster;
  auto cct = rados->cct;
  return ceph_create_with_context(cmount, cct);
}

// 为独立使用 libcephfs 的调用方建立客户端上下文和挂载句柄。
extern "C" int ceph_create(struct ceph_mount_info **cmount, const char * const id)
{
  CephInitParameters iparams(CEPH_ENTITY_TYPE_CLIENT);
  // 提供标识时用它构造集群客户端实体名。
  if (id) {
    iparams.name.set(CEPH_ENTITY_TYPE_CLIENT, id);
  }

  // 按库模式预初始化上下文，先应用环境变量中的配置。
  CephContext *cct = common_preinit(iparams, CODE_ENVIRONMENT_LIBRARY, 0);
  cct->_conf.parse_env(cct->get_module_type()); // environment variables coverride
  cct->_conf.apply_changes(nullptr);
  // 挂载句柄取得自己的引用后，创建者即可归还初始引用。
  int ret = ceph_create_with_context(cmount, cct);
  cct->put();
  cct = nullptr;
  return ret;
}

// 退出挂载但保留句柄，未连接时返回负错误码。
extern "C" int ceph_unmount(struct ceph_mount_info *cmount)
{
  return cmount->unmount();
}

// 中断会话而保留客户端对象，后续仍需释放句柄。
extern "C" int ceph_abort_conn(struct ceph_mount_info *cmount)
{
  return cmount->abort_conn();
}

// 仅允许释放已脱离挂载的句柄。
extern "C" int ceph_release(struct ceph_mount_info *cmount)
{
  // 仍在使用时拒绝删除，调用方可先执行卸载。
  if (cmount->is_mounted())
    return -EISCONN;
  // 析构会清理剩余资源，局部指针置空不会改写调用方变量。
  delete cmount;
  cmount = nullptr;
  return 0;
}

// 一次完成卸载、关闭和句柄销毁，调用后原指针失效。
extern "C" void ceph_shutdown(struct ceph_mount_info *cmount)
{
  cmount->shutdown();
  delete cmount;
  cmount = nullptr;
}

// 初始化后读取客户端实例编号，未初始化时用零表示尚不可取。
extern "C" uint64_t ceph_get_instance_id(struct ceph_mount_info *cmount)
{
  if (cmount->is_initialized())
    return cmount->get_client()->get_nodeid().v;
  return 0;
}

// 返回独立分配的本地地址文本，调用方负责释放。
extern "C" int ceph_getaddrs(struct ceph_mount_info *cmount, char** addrs)
{
  // 未初始化时尚无可供查询的消息通道。
  if (!cmount->is_initialized())
    return -ENOTCONN;
  auto s = cmount->getaddrs();
  // 复制字符串，使返回值在局部对象析构后依然有效。
  *addrs = strdup(s.c_str());
  return 0;
}

// 将配置文件路径列表交给句柄所在的上下文解析。
extern "C" int ceph_conf_read_file(struct ceph_mount_info *cmount, const char *path)
{
  return cmount->conf_read_file(path);
}

// 设置此挂载的创建掩码并返回新掩码。
extern "C" mode_t ceph_umask(struct ceph_mount_info *cmount, mode_t mode)
{
  return cmount->set_umask(mode);
}

// 从调用方参数中提取并应用 Ceph 配置。
extern "C" int ceph_conf_parse_argv(struct ceph_mount_info *cmount, int argc,
				     const char **argv)
{
  return cmount->conf_parse_argv(argc, argv);
}

// 让配置层按指定环境变量名读取选项。
extern "C" int ceph_conf_parse_env(struct ceph_mount_info *cmount, const char *name)
{
  return cmount->conf_parse_env(name);
}

// 通过句柄的上下文校验并应用单项设置。
extern "C" int ceph_conf_set(struct ceph_mount_info *cmount, const char *option,
			     const char *value)
{
  return cmount->conf_set(option, value);
}

// 将配置值写入调用方提供的定长缓冲区。
extern "C" int ceph_conf_get(struct ceph_mount_info *cmount, const char *option,
			     char *buf, size_t len)
{
  // 此入口要求提供存储，空指针直接报参数错误。
  if (!buf) {
    return -EINVAL;
  }
  return cmount->conf_get(option, buf, len);
}

// 挂载前以秒为单位设置客户端挂载超时。
extern "C" int ceph_set_mount_timeout(struct ceph_mount_info *cmount, uint32_t timeout) {
  // 已挂载时拒绝更改这次挂载的超时设置。
  if (cmount->is_mounted()) {
    return -EINVAL;
  }

  // 转为配置层接受的文本值，复用单项配置的校验和通知。
  auto timeout_str = stringify(timeout);
  return ceph_conf_set(cmount, "client_mount_timeout", timeout_str.c_str());
}

// 用同一个完成对象保存 MDS 异步命令的返回数据和 C 回调。
class CommandCContext : public Context {
public:
  // 记录回调及其用户指针，后者由调用方维持到通知结束。
  CommandCContext(libcephfs_c_completion_t c, void* ud) : c(c), ud(ud) {}

  // 将最终状态和两段借用数据交给调用方，需长期使用的内容应在回调内复制。
  void finish(int rc) {
    // 输出地址指向当前完成对象的成员，Context 在通知结束后销毁该对象。
    c(rc, outbl.c_str(), outbl.length(), outs.c_str(), outs.size(), ud);
  }

  // 命令汇总完成后调用的 C 函数。
  libcephfs_c_completion_t c;
  // 回传给调用方的私有上下文，库不负责释放。
  void* ud;
  // 保存命令二进制输出，直至完成通知返回。
  bufferlist outbl;
  // 保存独立于二进制结果的状态文本。
  std::string outs;
};

// 提交异步 MDS 命令，提交错误直接返回，完成结果通过回调传递。
extern "C" int ceph_mds_command2(struct ceph_mount_info *cmount,
    const char *mds_spec,
    const char **cmd,
    size_t cmdlen,
    const char *inbuf, size_t inbuflen,
    int one_shot,
    libcephfs_c_completion_t c,
    void* ud)
{
  bufferlist inbl;
  std::vector<string> cmdv;

  // 只要求客户端已初始化，命令无需依赖挂载根目录。
  if (!cmount->is_initialized()) {
    return -ENOTCONN;
  }

  // Construct inputs
  // 按参数个数依次复制命令字符串，保留原有次序。
  for (size_t i = 0; i < cmdlen; ++i) {
    cmdv.push_back(cmd[i]);
  }
  // 输入载荷按字节长度复制，可包含零字节。
  inbl.append(inbuf, inbuflen);

  // Issue remote command
  // 让输出存储和完成对象共同存活，避免提交函数返回后悬空。
  auto* ctx = new CommandCContext(c, ud);
  // Client 按目标分发并汇总完成通知，one_shot 随每个目标的命令状态保存。
  int r = cmount->get_client()->mds_command(mds_spec, cmdv, inbl, &ctx->outbl, &ctx->outs, ctx, one_shot);

  // 同步拒绝时没有后续完成通知，由提交方收回对象。
  if (r != 0) {
    delete ctx;
    return r;
  }

  // 提交成功后由完成路径管理上下文，零值不表示远端命令成功。
  return 0;
}


// 以等待对象把同一套异步命令接口封装为同步调用。
extern "C" int ceph_mds_command(struct ceph_mount_info *cmount,
    const char *mds_spec,
    const char **cmd,
    size_t cmdlen,
    const char *inbuf, size_t inbuflen,
    char **outbuf, size_t *outbuflen,
    char **outsbuf, size_t *outsbuflen)
{
  bufferlist inbl;
  bufferlist outbl;
  std::vector<string> cmdv;
  std::string outs;

  // 初始化前无法向 MDS 发命令，避免等待不存在的通知。
  if (!cmount->is_initialized()) {
    return -ENOTCONN;
  }

  // Construct inputs
  // 逐项构造命令参数，cmdlen 是字符串个数。
  for (size_t i = 0; i < cmdlen; ++i) {
    cmdv.push_back(cmd[i]);
  }
  // 将独立的输入载荷按 inbuflen 字节交给命令。
  inbl.append(inbuf, inbuflen);

  // Issue remote command
  // 栈上的等待对象和两个输出容器保留到命令完成。
  C_SaferCond cond;
  // 使用汇总完成通知唤醒当前调用者。
  int r = cmount->get_client()->mds_command(
      mds_spec,
      cmdv, inbl,
      &outbl, &outs,
      &cond);

  // 提交失败直接返回，跳过等待和输出分配。
  if (r != 0) {
    goto out;
  }

  // Wait for completion
  // 取得最终命令状态后才能读取两个结果容器。
  r = cond.wait();

  // Construct outputs
  // 即使远端返回错误也导出可用结果和状态说明。
  do_out_buffer(outbl, outbuf, outbuflen);
  do_out_buffer(outs, outsbuf, outsbuflen);

out:
  return r;
}

// 显式准备客户端资源，允许挂载前先发命令或调整默认身份。
extern "C" int ceph_init(struct ceph_mount_info *cmount)
{
  return cmount->init();
}

// 为后续挂载或回收会话选定文件系统。
extern "C" int ceph_select_filesystem(struct ceph_mount_info *cmount,
                                      const char *fs_name)
{
  // 拒绝空指针，空字符串仍可交给客户端作默认选择。
  if (fs_name == nullptr) {
    return -EINVAL;
  }

  return cmount->select_filesystem(fs_name);
}

// 按句柄默认身份挂载指定子树，允许省略显式初始化。
extern "C" int ceph_mount(struct ceph_mount_info *cmount, const char *root)
{
  std::string mount_root;
  // 未给根路径时保留空串，Client 从文件系统根开始解析。
  if (root)
    mount_root = root;
  // 以引用传入身份，因此内部按需初始化对默认身份的更新也会生效。
  return cmount->mount(mount_root, cmount->default_perms);
}

// 将句柄的挂载状态转换为 C 接口的零或一。
extern "C" int ceph_is_mounted(struct ceph_mount_info *cmount)
{
  return cmount->is_mounted() ? 1 : 0;
}

// 借出句柄内部的身份对象，调用方不能单独销毁它。
extern "C" struct UserPerm *ceph_mount_perms(struct ceph_mount_info *cmount)
{
  return &cmount->default_perms;
}

// 已挂载后查询客户端所连接文件系统的集群标识。
extern "C" int64_t ceph_get_fs_cid(struct ceph_mount_info *cmount)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 该编号标识选中的文件系统，区别于此客户端的实例编号。
  return cmount->get_client()->get_fs_cid();
}

// 在挂载前替换高层接口使用的默认身份。
extern "C" int ceph_mount_perms_set(struct ceph_mount_info *cmount,
				    struct UserPerm *perms)
{
  // 正在使用的挂载不允许通过此接口更换身份。
  if (cmount->is_mounted())
    return -EISCONN;
  // 赋值会复制补充组，后续无需借用原身份对象。
  cmount->default_perms = *perms;
  return 0;
}

// 已挂载时按默认身份查询路径所在文件系统的容量统计。
extern "C" int ceph_statfs(struct ceph_mount_info *cmount, const char *path,
			   struct statvfs *stbuf)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  return cmount->get_client()->statfs(path, stbuf, cmount->default_perms);
}

// Client 按本地地址匹配 OSD，仅在 OSDMap 版本变化时重新查找。
extern "C" int ceph_get_local_osd(struct ceph_mount_info *cmount)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  return cmount->get_client()->get_local_osd();
}

// 直接借用句柄保存的工作目录字符串，调用前须已有可用客户端。
extern "C" const char* ceph_getcwd(struct ceph_mount_info *cmount)
{
  return cmount->get_cwd(cmount->default_perms);
}

// 挂载后才能切换工作目录，成功时同步刷新句柄的路径副本。
extern "C" int ceph_chdir (struct ceph_mount_info *cmount, const char *s)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  return cmount->chdir(s, cmount->default_perms);
}

// 在已挂载的命名空间中按默认身份打开目录，输出可继续遍历的目录流。
extern "C" int ceph_opendir(struct ceph_mount_info *cmount,
			    const char *name, struct ceph_dir_result **dirpp)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  return cmount->get_client()->opendir(name, (dir_result_t **)dirpp, cmount->default_perms);
}

// 将已打开的目录描述符关联到目录流，成功后关闭目录流也会关闭该描述符。
extern "C" int ceph_fdopendir(struct ceph_mount_info *cmount, int dirfd,
                              struct ceph_dir_result **dirpp)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  return cmount->get_client()->fdopendir(dirfd, (dir_result_t **)dirpp, cmount->default_perms);
}

// 通过所属挂载释放目录流及其关联资源。
extern "C" int ceph_closedir(struct ceph_mount_info *cmount, struct ceph_dir_result *dirp)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  return cmount->get_client()->closedir(reinterpret_cast<dir_result_t*>(dirp));
}

// 读取下一项并借出目录流内的记录，空指针也可能表示出错。
extern "C" struct dirent * ceph_readdir(struct ceph_mount_info *cmount, struct ceph_dir_result *dirp)
{
  // 无挂载时用 errno 区分连接错误与正常读到目录末尾。
  if (!cmount->is_mounted()) {
    /* Client::readdir also sets errno to signal errors. */
    errno = ENOTCONN;
    return nullptr;
  }
  return cmount->get_client()->readdir(reinterpret_cast<dir_result_t*>(dirp));
}

// 挂载有效时把下一项目录记录写入调用方存储，返回值区分条目、末尾和错误。
extern "C" int ceph_readdir_r(struct ceph_mount_info *cmount, struct ceph_dir_result *dirp, struct dirent *de)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  return cmount->get_client()->readdir_r(reinterpret_cast<dir_result_t*>(dirp), de);
}

// 遍历时一并取得所需属性和可选的 inode 引用。
extern "C" int ceph_readdirplus_r(struct ceph_mount_info *cmount, struct ceph_dir_result *dirp,
				  struct dirent *de, struct ceph_statx *stx, unsigned want,
				  unsigned flags, struct Inode **out)
{
  // 已卸载的目录流不能用于继续获取元数据。
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 在移动目录游标前拒绝未知请求标志。
  if (flags & ~CEPH_REQ_FLAG_MASK)
    return -EINVAL;
  // want 指定属性集合，flags 控制请求行为，out 用于接收节点。
  return cmount->get_client()->readdirplus_r(reinterpret_cast<dir_result_t*>(dirp), de, stx, want, flags, out);
}

// 为同一文件的两个快照版本建立可分批推进的块差异扫描。
extern "C" int ceph_file_blockdiff_init(struct ceph_mount_info* cmount,
					const char* root_path,
					const char* rel_path,
					const char* snap1,
					const char* snap2,
					struct ceph_file_blockdiff_info* out_info)
{
  // 扫描依赖当前挂载持有的文件描述符。
  if (!cmount->is_mounted()) {
    return -ENOTCONN;
  }
  // 结果句柄和路径必须存在，两个快照名还必须非空。
  if (!out_info || !root_path || !rel_path ||
      !snap1 || !*snap1 || !snap2 || !*snap2) {
    return -EINVAL;
  }

  char snapdir[PATH_MAX];
  // 使用配置的快照目录名构造路径，避免写死目录名。
  cmount->conf_get("client_snapdir", snapdir, sizeof(snapdir) - 1);

  char path1[PATH_MAX];
  char path2[PATH_MAX];
  // construct snapshot paths for the files
  // 将同一个相对文件路径放到第一份快照下。
  int n = snprintf(path1, PATH_MAX, "%s/%s/%s/%s",
		   root_path, snapdir, snap1, rel_path);
  // 此处只捕获负值和恰等于容量的返回值，更长的截断结果未被覆盖。
  if (n < 0 || n == PATH_MAX) {
    errno = ENAMETOOLONG;
    return -errno;
  }
  // 保持根目录和相对路径不变，只替换快照名。
  n = snprintf(path2, PATH_MAX, "%s/%s/%s/%s",
	       root_path, snapdir, snap2, rel_path);
  // 第二条路径命中相同长度判断时直接返回负错误码。
  if (n < 0 || n == PATH_MAX) {
    return -ENAMETOOLONG;
  }

  // Client 打开两个版本并核对 inode 号相同，成功后将扫描起点置零。
  int r = cmount->get_client()->file_blockdiff_init_state(path1, path2,
							  cmount->default_perms,
							  (struct scan_state_t **)&(out_info->blockp));
  // 初始化失败时不发布挂载关联。
  if (r < 0) {
    return r;
  }

  // 后续扫描和结束操作都要回到创建状态的客户端。
  out_info->cmount = cmount;
  return 0;
}

// 取下一批可能变化的文件区间，布局不同等情况可能覆盖整个文件。
extern "C" int ceph_file_blockdiff(struct ceph_file_blockdiff_info* info,
				   struct ceph_file_blockdiff_changedblocks* blocks)
{
  // 原挂载失效后不能继续使用扫描状态。
  if (!info->cmount->is_mounted()) {
    return -ENOTCONN;
  }

  std::vector<std::pair<uint64_t,uint64_t>> _blocks;
  // 恢复上次请求留下的扫描位置和两份文件描述符。
  struct scan_state_t *state = reinterpret_cast<scan_state_t *>(info->blockp);

  // Client 用扫描位置构造元数据请求，解码结果后更新下一批起点。
  int r = info->cmount->get_client()->file_blockdiff(state, info->cmount->default_perms, &_blocks);
  // 失败直接返回，避免把未得到的区间当作空批次。
  if (r < 0) {
    return r;
  }

  // 先标记没有输出数组，区间数与扫描返回状态分开传递。
  blocks->b = NULL;
  blocks->num_blocks = _blocks.size();
  // 只有非空批次才为 C 调用方分配区间数组。
  if (blocks->num_blocks) {
    struct cblock *b = (struct cblock *)calloc(blocks->num_blocks, sizeof(struct cblock));
    // 分配失败时扫描位置可能已推进，这里不回退客户端状态。
    if (!b) {
      return -ENOMEM;
    }

    struct cblock *_b = b;
    // 按原顺序把每个文件字节偏移和长度写入连续的 C 记录。
    for (auto &_block : _blocks) {
      _b->offset = _block.first;
      _b->len = _block.second;
      ++_b;
    }

    // 填充完毕才交出数组首地址。
    blocks->b = b;
  }

  // 保留服务端返回的扫描状态，数组长度另见 num_blocks。
  return r;
}

// 归还单批结果并清空计数和指针，扫描状态仍可继续使用。
extern "C" void ceph_free_file_blockdiff_buffer(struct ceph_file_blockdiff_changedblocks* blocks)
{
  if (blocks->b) {
    free(blocks->b);
  }
  blocks->num_blocks = 0;
  blocks->b = NULL;
}

// 通过原客户端结束扫描并释放两份文件的关联状态。
extern "C" int ceph_file_blockdiff_finish(struct ceph_file_blockdiff_info* info)
{
  // 卸载后此入口会拒绝清理，应先结束扫描再卸载。
  if (!info->cmount->is_mounted()) {
    return -ENOTCONN;
  }

  struct scan_state_t *state = reinterpret_cast<scan_state_t *>(info->blockp);
  return info->cmount->get_client()->file_blockdiff_finish(state);
}

// 第二版差异游标复用旧版目录对并增加元数据比较选项。
struct ceph_snapdiff_info2
{
  // 内嵌旧版状态，使两版能共享读取和关闭流程。
  struct ceph_snapdiff_info info;  // embedded legacy (v1) structure
  // 每次读取都沿用打开时指定的元数据比较位。
  unsigned diff_mask;              // snapdiff file metadata mask (CEPH_SNAPDIFF_*)
};

// 选择可遍历的快照目录，另一侧只需提供用于比较的快照编号。
static int _do_open_snapdiff(struct ceph_mount_info* cmount,
                             const char* root_path,
                             const char* rel_path,
                             const char* snap1,
                             const char* snap2,
                             struct ceph_dir_result** dir1_out,
                             struct ceph_dir_result** dir_aux_out)
{
  char full_path1[PATH_MAX];
  char snapdir[PATH_MAX];
  // 两条路径共用挂载配置中的快照目录名。
  cmount->conf_get("client_snapdir", snapdir, sizeof(snapdir) - 1);
  // 拼出第一份快照下待比较目录的完整路径。
  int n = snprintf(full_path1, PATH_MAX,
    "%s/%s/%s/%s", root_path, snapdir, snap1, rel_path);
  // 判断仅覆盖格式化失败和所需长度恰等于容量的情况。
  if (n < 0 || n == PATH_MAX) {
    errno = ENAMETOOLONG;
    return -errno;
  }
  char full_path2[PATH_MAX];
  // 用同一相对路径定位另一份快照中的目录。
  n = snprintf(full_path2, PATH_MAX,
    "%s/%s/%s/%s", root_path, snapdir, snap2, rel_path);
  // 第二条路径同样未拦截返回值大于容量的截断情况。
  if (n < 0 || n == PATH_MAX) {
    errno = ENAMETOOLONG;
    return -errno;
  }

  // 优先让第一份快照提供遍历游标。
  int r = ceph_opendir(cmount, full_path1, dir1_out);
  // 首次打开的任何非零结果都会触发换边尝试。
  if (r != 0) {
    //it's OK to have one of the snap paths absent - attempting another one
    r = ceph_opendir(cmount, full_path2, dir1_out);
    // 两边均打不开时统一报告路径不存在，原始错误不再区分。
    if (r != 0) {
      // both snaps are absent, giving up
      errno = ENOENT;
      return -errno;
    }
    // 交换后 snap2 指向仍需从根目录取得编号的那一侧。
    std::swap(snap1, snap2); // will use snap1 to learn snap_other below
  } else {
    // trying to open second snapshot to learn snapid and
    // get the entry loaded into the client cache if any.
    // 主目录打开成功时优先让辅助游标也指向对应子目录。
    r = ceph_opendir(cmount, full_path2, dir_aux_out);
    //paranoic, rely on this value below
    // 打开失败则清空辅助指针，触发快照根目录回退。
    *dir_aux_out = (r == 0) ? *dir_aux_out : nullptr;
  }
  // 某一侧缺少子目录时，仍可通过该快照根节点确定比较对象。
  if (!*dir_aux_out) {
    // now trying to learn the second snapshot's id by using snapshot's root
    n = snprintf(full_path2, PATH_MAX,
        "%s/%s/%s", root_path, snapdir, snap2);
    ceph_assert(n > 0 && n < PATH_MAX); //we've already checked above
                                        //that longer string fits.
                                        // Hence unlikely to assert
    // 只需读取辅助目录的快照编号，无需遍历该根目录。
    r = ceph_opendir(cmount, full_path2, dir_aux_out);
    // 根目录也打不开时交给外层关闭已经打开的主目录。
    if (r != 0) {
      return r;
    }
  }

  return 0;
}

// 在调用方提供的旧版结构中建立快照差异游标。
extern "C" int ceph_open_snapdiff(struct ceph_mount_info* cmount,
                                  const char* root_path,
                                  const char* rel_path,
                                  const char* snap1,
                                  const char* snap2,
                                  struct ceph_snapdiff_info* out)
{
  // 未挂载时同步设置 errno 并返回其负值。
  if (!cmount->is_mounted()) {
    /* we set errno to signal errors. */
    errno = ENOTCONN;
    return -errno;
  }
  // 校验输出和两个路径指针，快照名还需至少一个字符。
  if (!out || !root_path || !rel_path ||
      !snap1 || !*snap1 || !snap2 || !*snap2) {
    errno = EINVAL;
    return -errno;
  }
  // 预先记录所属挂载并清空目录槽，使部分成功也能统一关闭。
  out->cmount = cmount;
  out->dir1 = out->dir_aux = nullptr;

  // 将两个输出槽交给共用的目录选择逻辑。
  int r = _do_open_snapdiff(cmount, root_path,
                            rel_path, snap1, snap2,
                            reinterpret_cast<struct ceph_dir_result**>(&out->dir1),
                            reinterpret_cast<struct ceph_dir_result**>(&out->dir_aux));
  // 任一后续步骤失败都要释放此前成功打开的目录。
  if (r < 0) {
    ceph_close_snapdiff(out);
  }

  return r;
}

// 分配由库管理的新版游标并保存本次比较掩码。
extern "C" int ceph_open_snapdiff2(struct ceph_mount_info* cmount,
                                   const char* root_path,
                                   const char* rel_path,
                                   const char* snap1,
                                   const char* snap2,
                                   unsigned diff_mask,
                                   struct ceph_snapdiff_info2** out) {
  // 先检查挂载，避免为无效会话分配游标。
  if (!cmount->is_mounted()) {
    errno = ENOTCONN;
    return -errno;
  }
  // 输出指针、根路径、相对路径以及非空快照名均为必需。
  if (!out || !root_path || !rel_path ||
      !snap1 || !*snap1 || !snap2 || !*snap2) {
    errno = EINVAL;
    return -errno;
  }

  // 采用不抛异常的分配方式，将失败转换为内存不足。
  *out = new (std::nothrow) ceph_snapdiff_info2;
  if (!*out) {
    errno = ENOMEM;
    return -errno;
  }

  // 两个目录初始为空，清理时可区分实际已打开的部分。
  (*out)->info.cmount = cmount;
  (*out)->info.dir1 = nullptr;
  (*out)->info.dir_aux = nullptr;
  // 保留调用方的比较范围，读取时无需再次指定。
  (*out)->diff_mask = diff_mask;

  // 复用旧版目录打开策略，比较掩码到读目录时才使用。
  int r = _do_open_snapdiff(cmount, root_path,
                            rel_path, snap1, snap2,
                            reinterpret_cast<struct ceph_dir_result**>(&(*out)->info.dir1),
                            reinterpret_cast<struct ceph_dir_result**>(&(*out)->info.dir_aux));
  // 先关闭嵌入状态中的目录，再销毁外层对象并撤回输出指针。
  if (r < 0) {
    ceph_close_snapdiff(&(*out)->info);
    delete *out;
    *out = nullptr;
  }

  return r;
}

// 从主目录取下一项差异，辅助目录只提供另一侧的快照编号。
static int _do_readdir_snapdiff(struct ceph_mount_info* cmount,
                                struct ceph_dir_result* dir1,
                                struct ceph_dir_result* dir_aux,
                                struct ceph_snapdiff_entry_t* out,
                                unsigned diff_mask)
{
  // 将两个 C 句柄还原为客户端目录流。
  dir_result_t* d1 = reinterpret_cast<dir_result_t*>(dir1);
  dir_result_t* d2 = reinterpret_cast<dir_result_t*>(dir_aux);
  // 两侧都须有可用节点，缺失时无法取得比较所需的快照身份。
  if (!d1 || !d2 || !d1->inode || !d2->inode) {
    errno = EINVAL;
    return -errno;
  }
  snapid_t snapid;
  // 由 Client 推进主游标，并填充目录项和所属快照编号。
  int r = cmount->get_client()->readdir_snapdiff(
    d1,
    d2->inode->snapid,
    diff_mask,
    &(out->dir_entry),
    &snapid);
  // 仅在非负返回时转换编号，是否得到条目仍以读取状态为准。
  if (r >= 0) {
    // converting snapid_t to uint64_t to avoid snapid_t exposure
    out->snapid = snapid;
  }
  return r;
}

// 旧版读取固定传零掩码，沿用默认差异比较方式。
extern "C" int ceph_readdir_snapdiff(struct ceph_snapdiff_info* snapdiff,
                                     struct ceph_snapdiff_entry_t* out)
{
  // 缺少游标、所属挂载或有效连接时统一报告未连接。
  if (!snapdiff || !snapdiff->cmount || !snapdiff->cmount->is_mounted()) {
    /* also sets errno to signal errors. */
    errno = ENOTCONN;
    return -errno;
  }

  return _do_readdir_snapdiff(snapdiff->cmount, snapdiff->dir1,
                              snapdiff->dir_aux, out, 0);
}

// 新版读取复用打开时保存在游标中的元数据掩码。
extern "C" int ceph_readdir_snapdiff2(struct ceph_snapdiff_info2* snapdiff,
                                      struct ceph_snapdiff_entry_t* out)
{
  // 在访问内嵌目录对前确认原挂载仍有效。
  if (!snapdiff || !snapdiff->info.cmount || !snapdiff->info.cmount->is_mounted()) {
    errno = ENOTCONN;
    return -errno;
  }

  return _do_readdir_snapdiff(snapdiff->info.cmount, snapdiff->info.dir1,
                              snapdiff->info.dir_aux, out, snapdiff->diff_mask);
}

// 关闭旧版差异游标持有的目录，结构内存仍由调用方管理。
extern "C" int ceph_close_snapdiff(struct ceph_snapdiff_info* snapdiff)
{
  // 游标已关闭或挂载已失效时不能再次使用其目录指针。
  if (!snapdiff || !snapdiff->cmount || !snapdiff->cmount->is_mounted()) {
    /* also sets errno to signal errors. */
    errno = ENOTCONN;
    return -errno;
  }
  // 辅助目录可能未打开，仅释放已经取得的句柄。
  if (snapdiff->dir_aux) {
    ceph_closedir(snapdiff->cmount, snapdiff->dir_aux);
  }
  // 即使辅助目录关闭失败也继续关闭主目录。
  if (snapdiff->dir1) {
    ceph_closedir(snapdiff->cmount, snapdiff->dir1);
  }
  // 清空挂载和目录关联，后续读取会返回未连接。
  snapdiff->cmount = nullptr;
  snapdiff->dir1 = snapdiff->dir_aux = nullptr;
  return 0;
}

// 关闭新版游标并销毁库分配的外层对象。
extern "C" int ceph_close_snapdiff2(struct ceph_snapdiff_info2* snapdiff)
{
  // 空游标没有可关闭的会话，按未连接返回。
  if (!snapdiff) {
    /* also sets errno to signal errors. */
    errno = ENOTCONN;
    return -errno;
  }

  // 即使内层关闭报错也会删除外层对象，不能用原指针重试。
  int r = ceph_close_snapdiff(&snapdiff->info);
  delete snapdiff;
  return r;
}

// 挂载有效时批量读取完整目录项，缓冲区容量以字节计。
extern "C" int ceph_getdents(struct ceph_mount_info *cmount, struct ceph_dir_result *dirp,
			     char *buf, int buflen)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 复用目录流当前位置，返回本次装入的字节数或错误。
  return cmount->get_client()->getdents(reinterpret_cast<dir_result_t*>(dirp), buf, buflen);
}

// 按调用方给出的字节容量批量读取名称。
extern "C" int ceph_getdnames(struct ceph_mount_info *cmount, struct ceph_dir_result *dirp,
			      char *buf, int buflen)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 走仅打包名称的分支，省去完整目录项中的其他字段。
  return cmount->get_client()->getdnames(reinterpret_cast<dir_result_t*>(dirp), buf, buflen);
}

// 将已打开的目录流回绕到开头，未挂载时静默返回。
extern "C" void ceph_rewinddir(struct ceph_mount_info *cmount, struct ceph_dir_result *dirp)
{
  // 该接口没有错误返回槽，卸载后保留原游标不动。
  if (!cmount->is_mounted())
    return;
  cmount->get_client()->rewinddir(reinterpret_cast<dir_result_t*>(dirp));
}

// 取得可供后续定位的目录游标值，未挂载时返回负错误码。
extern "C" int64_t ceph_telldir(struct ceph_mount_info *cmount, struct ceph_dir_result *dirp)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 返回的定位值供 seekdir 恢复目录遍历位置。
  return cmount->get_client()->telldir(reinterpret_cast<dir_result_t*>(dirp));
}

// 恢复目录遍历位置，挂载失效时不再操作原目录流。
extern "C" void ceph_seekdir(struct ceph_mount_info *cmount, struct ceph_dir_result *dirp, int64_t offset)
{
  if (!cmount->is_mounted())
    return;
  // offset 使用目录游标的编码，不能按普通文件字节偏移推算。
  cmount->get_client()->seekdir(reinterpret_cast<dir_result_t*>(dirp), offset);
}

// 预查当前身份能否删除目录项，不执行删除。
extern "C" int ceph_may_delete(struct ceph_mount_info *cmount, const char *path)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // Client 不跟随末端符号链接，并按权限检查配置决定是否校验删除权。
  return cmount->get_client()->may_delete(path, cmount->default_perms);
}

// 在已挂载的命名空间中为已有节点增加硬链接。
extern "C" int ceph_link (struct ceph_mount_info *cmount, const char *existing,
			  const char *newname)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 用同一默认身份解析源路径并在目标父目录下建立新名称。
  return cmount->get_client()->link(existing, newname, cmount->default_perms);
}

// 在当前挂载内删除路径对应的目录项。
extern "C" int ceph_unlink(struct ceph_mount_info *cmount, const char *path)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 由 Client 按默认身份处理解除链接，其他硬链接仍可引用该节点。
  return cmount->get_client()->unlink(path, cmount->default_perms);
}

// 在指定目录描述符的上下文中删除目录项。
extern "C" int ceph_unlinkat(struct ceph_mount_info *cmount, int dirfd, const char *relpath, int flags)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 保留删除标志，由 Client 区分普通解除链接和移除目录。
  return cmount->get_client()->unlinkat(dirfd, relpath, flags, cmount->default_perms);
}

// 在同一挂载中把源名称移到目标路径。
extern "C" int ceph_rename(struct ceph_mount_info *cmount, const char *from,
			   const char *to)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 源、目标路径共用一次重命名操作和同一调用身份。
  return cmount->get_client()->rename(from, to, cmount->default_perms);
}

// dirs
// 按给定权限位创建一级目录，要求挂载有效。
extern "C" int ceph_mkdir(struct ceph_mount_info *cmount, const char *path, mode_t mode)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 创建身份取自挂载，mode 提供新目录的模式位。
  return cmount->get_client()->mkdir(path, mode, cmount->default_perms);
}

// 挂载后可相对已打开的目录创建子目录。
extern "C" int ceph_mkdirat(struct ceph_mount_info *cmount, int dirfd, const char *relpath,
                            mode_t mode)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 用 dirfd 指定相对路径起点，避免先切换工作目录。
  return cmount->get_client()->mkdirat(dirfd, relpath, mode, cmount->default_perms);
}

// 为挂载内的目录创建命名快照并附带调用方元数据。
extern "C" int ceph_mksnap(struct ceph_mount_info *cmount, const char *path, const char *name,
                           mode_t mode, struct snap_metadata *snap_metadata, size_t nr_snap_metadata)
{
  // 未挂载时直接退出，无需读取元数据数组。
  if (!cmount->is_mounted())
    return -ENOTCONN;
  size_t i = 0;
  std::map<std::string, std::string> metadata;
  // 按记录数逐项复制键值，重复键由 emplace 保留首次插入的值。
  while (i < nr_snap_metadata) {
    metadata.emplace(snap_metadata[i].key, snap_metadata[i].value);
    ++i;
  }
  // 将目录、快照名、权限模式和整理后的元数据一起交给 Client。
  return cmount->get_client()->mksnap(path, name, cmount->default_perms, mode, metadata);
}

// 删除指定目录下的命名快照。
extern "C" int ceph_rmsnap(struct ceph_mount_info *cmount, const char *path, const char *name)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 末尾的真值要求执行删除快照的权限检查。
  return cmount->get_client()->rmsnap(path, name, cmount->default_perms, true);
}

// 对挂载内的快照执行指定的元数据操作。
extern "C" int ceph_do_snap_md_op(struct ceph_mount_info* cmount,
                                  const char* path, const char* md_key,
                                  const char* md_val,
                                  const unsigned int op_flag)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;

  // 操作标志与键值一起传入，访问身份沿用挂载默认值。
  return cmount->get_client()->do_snap_md_op(path, md_key, md_val, op_flag,
                                             cmount->default_perms);
}

// 创建整条目录路径中缺失的层级。
extern "C" int ceph_mkdirs(struct ceph_mount_info *cmount, const char *path, mode_t mode)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 由 Client 逐层解析路径，并将模式应用于需要新建的目录。
  return cmount->get_client()->mkdirs(path, mode, cmount->default_perms);
}

// 从有效挂载中移除目录。
extern "C" int ceph_rmdir(struct ceph_mount_info *cmount, const char *path)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 走目录删除语义，由客户端和服务端判断是否允许移除。
  return cmount->get_client()->rmdir(path, cmount->default_perms);
}

// symlinks
// 读取符号链接保存的目标文本，长度上限按字节传入。
extern "C" int ceph_readlink(struct ceph_mount_info *cmount, const char *path,
			     char *buf, int64_t size)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 按返回字节数使用结果，不能假定末尾另有零字符。
  return cmount->get_client()->readlink(path, buf, size, cmount->default_perms);
}

// 相对目录描述符定位符号链接并读取其内容。
extern "C" int ceph_readlinkat(struct ceph_mount_info *cmount, int dirfd,
                               const char *relpath, char *buf, int64_t size)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // dirfd 约束链接的查找起点，读出的目标文本不在此处解析。
  return cmount->get_client()->readlinkat(dirfd, relpath, buf, size, cmount->default_perms);
}

// 在已挂载路径下建立符号链接。
extern "C" int ceph_symlink(struct ceph_mount_info *cmount, const char *existing,
			    const char *newname)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // existing 是写入链接的目标文本，newname 才是要新建的目录项。
  return cmount->get_client()->symlink(existing, newname, cmount->default_perms);
}

// 在指定目录下创建符号链接并保留原目标文本。
extern "C" int ceph_symlinkat(struct ceph_mount_info *cmount, const char *existing, int dirfd,
                            const char *newname)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 目录描述符只参与新名称的定位。
  return cmount->get_client()->symlinkat(existing, dirfd, newname, cmount->default_perms);
}

// 根据已打开的描述符获取调用方选择的扩展状态字段。
extern "C" int ceph_fstatx(struct ceph_mount_info *cmount, int fd, struct ceph_statx *stx,
                            unsigned int want, unsigned int flags)
{
  // 先确认描述符所属的挂载仍有效，再检查查询标志。
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 拒绝请求掩码之外的标志，避免将未知位交给属性查询。
  if (flags & ~CEPH_REQ_FLAG_MASK)
    return -EINVAL;
  // 将字段选择和查询行为分开传给 Client。
  return cmount->get_client()->fstatx(fd, stx, cmount->default_perms,
                                      want, flags);
}

// 相对目录描述符查询扩展状态，并按编译时可用的标志校验请求。
extern "C" int ceph_statxat(struct ceph_mount_info *cmount, int dirfd, const char *relpath,
                            struct ceph_statx *stx, unsigned int want, unsigned int flags)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
// 支持空路径时允许额外的 AT_EMPTY_PATH 位，否则只接受通用请求位。
#ifdef CEPH_AT_EMPTY_PATH
  if (flags & ~CEPH_AT_EMPTY_PATH)
#else
  if (flags & ~CEPH_REQ_FLAG_MASK)
#endif
    return -EINVAL;
  // 通过校验后由 Client 结合 dirfd 和相对路径定位节点。
  return cmount->get_client()->statxat(dirfd, relpath, stx, cmount->default_perms,
                                       want, flags);
}

// 对已挂载路径查询指定的扩展属性字段。
extern "C" int ceph_statx(struct ceph_mount_info *cmount, const char *path,
			  struct ceph_statx *stx, unsigned int want, unsigned int flags)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 校验的是行为标志，want 中的属性选择单独传递。
  if (flags & ~CEPH_REQ_FLAG_MASK)
    return -EINVAL;
  // 用挂载身份解析路径并将结果写入 stx。
  return cmount->get_client()->statx(path, stx, cmount->default_perms,
				     want, flags);
}

// 通过已打开的描述符修改节点属性。
extern "C" int ceph_fsetattrx(struct ceph_mount_info *cmount, int fd,
			      struct ceph_statx *stx, int mask)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // mask 只选取 stx 中本次要写回的字段。
  return cmount->get_client()->fsetattrx(fd, stx, mask, cmount->default_perms);
}

// 在挂载内按路径修改选中的节点属性。
extern "C" int ceph_setattrx(struct ceph_mount_info *cmount, const char *relpath,
			    struct ceph_statx *stx, int mask, int flags)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 未知路径请求标志在修改发生前即被拒绝。
  if (flags & ~CEPH_REQ_FLAG_MASK)
    return -EINVAL;
  // 分别传入更新字段掩码和路径解析标志。
  return cmount->get_client()->setattrx(relpath, stx, mask,
					cmount->default_perms, flags);
}

// *xattr() calls supporting samba/vfs
// 查询路径指向节点的一个扩展属性，值按字节返回。
extern "C" int ceph_getxattr(struct ceph_mount_info *cmount, const char *path, const char *name, void *value, size_t size)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;

  // 由默认身份读取指定名称，容量为零时可查询所需长度。
  return cmount->get_client()->getxattr(path, name, value, size, cmount->default_perms);
}

// 查询末端符号链接自身的扩展属性。
extern "C" int ceph_lgetxattr(struct ceph_mount_info *cmount, const char *path, const char *name, void *value, size_t size)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 使用不跟随末端链接的查找方式，避免读到目标节点的值。
  return cmount->get_client()->lgetxattr(path, name, value, size, cmount->default_perms);
}

// 从已打开文件取得指定扩展属性。
extern "C" int ceph_fgetxattr(struct ceph_mount_info *cmount, int fd, const char *name, void *value, size_t size)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 用挂载内描述符定位节点，省去重新遍历路径。
  return cmount->get_client()->fgetxattr(fd, name, value, size, cmount->default_perms);
}


// 列出路径目标上的扩展属性名。
extern "C" int ceph_listxattr(struct ceph_mount_info *cmount, const char *path, char *list, size_t size)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // list 接收以零字符分隔的名称，size 表示总字节容量。
  return cmount->get_client()->listxattr(path, list, size, cmount->default_perms);
}

// 列出路径末端节点自身的扩展属性名。
extern "C" int ceph_llistxattr(struct ceph_mount_info *cmount, const char *path, char *list, size_t size)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 保留符号链接本身作为查询对象，列表中不包含属性值。
  return cmount->get_client()->llistxattr(path, list, size, cmount->default_perms);
}

// 列出描述符对应节点的扩展属性名。
extern "C" int ceph_flistxattr(struct ceph_mount_info *cmount, int fd, char *list, size_t size)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 按调用方给出的字节容量返回名称列表或所需大小。
  return cmount->get_client()->flistxattr(fd, list, size, cmount->default_perms);
}

// 从路径目标删除一个命名扩展属性。
extern "C" int ceph_removexattr(struct ceph_mount_info *cmount, const char *path, const char *name)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 访问身份来自挂载，删除范围由属性名限定。
  return cmount->get_client()->removexattr(path, name, cmount->default_perms);
}

// 删除末端符号链接本身的命名属性。
extern "C" int ceph_lremovexattr(struct ceph_mount_info *cmount, const char *path, const char *name)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 不沿链接转到目标，避免修改另一节点的属性。
  return cmount->get_client()->lremovexattr(path, name, cmount->default_perms);
}

// 根据打开文件的描述符移除扩展属性。
extern "C" int ceph_fremovexattr(struct ceph_mount_info *cmount, int fd, const char *name)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 使用描述符对应的节点，即使其目录项已经改名也无需旧路径。
  return cmount->get_client()->fremovexattr(fd, name, cmount->default_perms);
}

// 在路径目标上写入一项二进制扩展属性。
extern "C" int ceph_setxattr(struct ceph_mount_info *cmount, const char *path, const char *name, const void *value, size_t size, int flags)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 值按 size 字节传入，flags 可约束仅创建或仅替换。
  return cmount->get_client()->setxattr(path, name, value, size, flags, cmount->default_perms);
}

// 为路径末端节点自身设置扩展属性。
extern "C" int ceph_lsetxattr(struct ceph_mount_info *cmount, const char *path, const char *name, const void *value, size_t size, int flags)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 不跟随末端链接，同时保留调用方对创建或替换的限制。
  return cmount->get_client()->lsetxattr(path, name, value, size, flags, cmount->default_perms);
}

// 通过描述符更新已打开文件的扩展属性。
extern "C" int ceph_fsetxattr(struct ceph_mount_info *cmount, int fd, const char *name, const void *value, size_t size, int flags)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 属性值长度独立传入，内含零字节也能保留。
  return cmount->get_client()->fsetxattr(fd, name, value, size, flags, cmount->default_perms);
}
/* end xattr support */

// 挂载后查询跟随符号链接所得目标的传统 stat 信息。
extern "C" int ceph_stat(struct ceph_mount_info *cmount, const char *path, struct stat *stbuf)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  return cmount->get_client()->stat(path, stbuf, cmount->default_perms);
}

// 利用挂载内描述符读取传统文件状态，避免再次查找路径。
extern "C" int ceph_fstat(struct ceph_mount_info *cmount, int fd, struct stat *stbuf)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  return cmount->get_client()->fstat(fd, stbuf, cmount->default_perms);
}

// 查询路径末端自身的传统状态，保留符号链接类型。
extern int ceph_lstat(struct ceph_mount_info *cmount, const char *path, struct stat *stbuf)
{
   if (!cmount->is_mounted())
    return -ENOTCONN;
  return cmount->get_client()->lstat(path, stbuf, cmount->default_perms);
}

// 以挂载默认身份修改路径目标的权限位。
extern "C" int ceph_chmod(struct ceph_mount_info *cmount, const char *path, mode_t mode)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  return cmount->get_client()->chmod(path, mode, cmount->default_perms);
}
// 对末端链接自身请求更改模式，不跟随至目标。
extern "C" int ceph_lchmod(struct ceph_mount_info *cmount, const char *path, mode_t mode)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  return cmount->get_client()->lchmod(path, mode, cmount->default_perms);
}
// 通过挂载内已打开的文件修改权限位。
extern "C" int ceph_fchmod(struct ceph_mount_info *cmount, int fd, mode_t mode)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  return cmount->get_client()->fchmod(fd, mode, cmount->default_perms);
}

// 相对目录描述符定位待修改权限的节点。
extern "C" int ceph_chmodat(struct ceph_mount_info *cmount, int dirfd, const char *relpath,
                            mode_t mode, int flags) {
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 将路径行为标志和新模式分开传递，调用者身份仍取挂载默认值。
  return cmount->get_client()->chmodat(dirfd, relpath, mode, flags, cmount->default_perms);
}

// 以默认身份请求更改路径目标的所有者和所属组。
extern "C" int ceph_chown(struct ceph_mount_info *cmount, const char *path,
			  uid_t uid, gid_t gid)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // uid 和 gid 表示新的归属，鉴权仍使用发起请求的身份。
  return cmount->get_client()->chown(path, uid, gid, cmount->default_perms);
}
// 借助已打开的描述符变更节点归属。
extern "C" int ceph_fchown(struct ceph_mount_info *cmount, int fd,
			   uid_t uid, gid_t gid)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  return cmount->get_client()->fchown(fd, uid, gid, cmount->default_perms);
}
// 更改末端符号链接本身的所有者和组。
extern "C" int ceph_lchown(struct ceph_mount_info *cmount, const char *path,
			   uid_t uid, gid_t gid)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  return cmount->get_client()->lchown(path, uid, gid, cmount->default_perms);
}

// 以目录描述符为相对路径起点变更节点归属。
extern "C" int ceph_chownat(struct ceph_mount_info *cmount, int dirfd, const char *relpath,
                            uid_t uid, gid_t gid, int flags) {
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 将新用户、组和路径标志一并交给 Client 验证。
  return cmount->get_client()->chownat(dirfd, relpath, uid, gid, flags, cmount->default_perms);
}

// 对挂载内路径按秒设置访问和修改时间。
extern "C" int ceph_utime(struct ceph_mount_info *cmount, const char *path,
			  struct utimbuf *buf)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  return cmount->get_client()->utime(path, buf, cmount->default_perms);
}

// 通过文件描述符按秒更新访问和修改时间。
extern "C" int ceph_futime(struct ceph_mount_info *cmount, int fd,
                           struct utimbuf *buf)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  return cmount->get_client()->futime(fd, buf, cmount->default_perms);
}

// 用两项 timeval 为路径目标提供带微秒分量的访问和修改时间。
extern "C" int ceph_utimes(struct ceph_mount_info *cmount, const char *path,
                           struct timeval times[2])
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  return cmount->get_client()->utimes(path, times, cmount->default_perms);
}

// 使用微秒精度的时间参数更新末端链接本身。
extern "C" int ceph_lutimes(struct ceph_mount_info *cmount, const char *path,
                            struct timeval times[2])
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  return cmount->get_client()->lutimes(path, times, cmount->default_perms);
}

// 通过已打开文件应用带微秒分量的时间数组。
extern "C" int ceph_futimes(struct ceph_mount_info *cmount, int fd,
                            struct timeval times[2])
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  return cmount->get_client()->futimes(fd, times, cmount->default_perms);
}

// 按描述符传入访问时间和修改时间，timespec 的小数部分以纳秒计。
extern "C" int ceph_futimens(struct ceph_mount_info *cmount, int fd,
                            struct timespec times[2])
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  return cmount->get_client()->futimens(fd, times, cmount->default_perms);
}

// 从指定目录定位节点并传入带纳秒分量的时间值。
extern "C" int ceph_utimensat(struct ceph_mount_info *cmount, int dirfd, const char *relpath,
                              struct timespec times[2], int flags) {
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 路径标志独立控制查找行为，时间数组仍按访问、修改的顺序传递。
  return cmount->get_client()->utimensat(dirfd, relpath, times, flags, cmount->default_perms);
}

// 对挂载内文件申请或释放整文件锁。
extern "C" int ceph_flock(struct ceph_mount_info *cmount, int fd, int operation,
			  uint64_t owner)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 将锁操作和所有者标识一起交给 Client，以区分共享描述符的不同锁持有者。
  return cmount->get_client()->flock(fd, operation, owner);
}

// 探测给定字节区间的记录锁冲突，不取得锁。
extern "C" int ceph_getlk(struct ceph_mount_info *cmount, int fd, struct flock *fl,
			  uint64_t owner)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // fl 同时描述待检查的范围并接收冲突信息。
  return cmount->get_client()->getlk(fd, fl, owner);
}

// 为指定所有者设置或解除文件区间锁。
extern "C" int ceph_setlk(struct ceph_mount_info *cmount, int fd, struct flock *fl,
			  uint64_t owner, int sleep)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // sleep 表示冲突时是否允许等待，取值不表示睡眠秒数。
  return cmount->get_client()->setlk(fd, fl, owner, sleep);
}

// 按路径把文件调整到指定的字节长度。
extern "C" int ceph_truncate(struct ceph_mount_info *cmount, const char *path,
			     int64_t size)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 以挂载默认身份请求修改文件大小，传入的是目标总长。
  return cmount->get_client()->truncate(path, size, cmount->default_perms);
}

// file ops
// 在挂载目录树中创建指定类型的节点。
extern "C" int ceph_mknod(struct ceph_mount_info *cmount, const char *path,
			  mode_t mode, dev_t rdev)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // mode 携带节点类型及权限，设备节点另用 rdev 标识设备。
  return cmount->get_client()->mknod(path, mode, cmount->default_perms, rdev);
}

// 按路径打开或创建文件，成功返回本客户端管理的描述符。
extern "C" int ceph_open(struct ceph_mount_info *cmount, const char *path,
			 int flags, mode_t mode)
{
  // 未挂载时无法建立文件句柄，直接报告未连接。
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 以默认身份检查路径和打开权限，创建时才使用新文件模式。
  return cmount->get_client()->open(path, flags, cmount->default_perms, mode);
}

// 在给定目录描述符的上下文中打开或创建文件。
extern "C" int ceph_openat(struct ceph_mount_info *cmount, int dirfd, const char *relpath,
                           int flags, mode_t mode)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 相对路径由 dirfd 定位，打开标志与创建模式分别生效。
  return cmount->get_client()->openat(dirfd, relpath, flags, cmount->default_perms, mode);
}

// 打开文件时附带新建文件的条带布局和目标数据池。
extern "C" int ceph_open_layout(struct ceph_mount_info *cmount, const char *path, int flags,
    mode_t mode, int stripe_unit, int stripe_count, int object_size, const char *data_pool)
{
  // 布局参数只沿已挂载客户端的打开路径传递。
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 条带单元和对象大小以字节计，条带数表示一组中轮转写入的对象数。
  return cmount->get_client()->open(path, flags, cmount->default_perms, mode,
				    stripe_unit, stripe_count,
				    object_size, data_pool);
}

// 关闭当前挂载分配的文件描述符。
extern "C" int ceph_close(struct ceph_mount_info *cmount, int fd)
{
  // 已卸载时原描述符表不可用，不能再借此关闭文件。
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 交由 Client 释放打开状态并返回关闭结果，不能再凭旧编号访问原文件。
  return cmount->get_client()->close(fd);
}

// 按指定基准移动文件位置，成功返回新的字节偏移。
extern "C" int64_t ceph_lseek(struct ceph_mount_info *cmount, int fd,
			     int64_t offset, int whence)
{
  // 只有原挂载仍可用时才解析文件位置基准。
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 由 Client 按 whence 解释有符号偏移并更新句柄位置。
  return cmount->get_client()->lseek(fd, offset, whence);
}

// 从文件读取至多 size 字节，返回实际读取量或负错误码。
extern "C" int ceph_read(struct ceph_mount_info *cmount, int fd, char *buf,
			 int64_t size, int64_t offset)
{
  // 挂载失效时先于描述符查找返回未连接。
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 负偏移使用句柄当前位置，Client 根据内联数据、缓存能力和直接读标志选择数据来源。
  return cmount->get_client()->read(fd, buf, size, offset);
}

// 从指定文件偏移开始分散读取到多个缓冲区。
extern "C" int ceph_preadv(struct ceph_mount_info *cmount, int fd,
              const struct iovec *iov, int iovcnt, int64_t offset)
{
  // 未挂载时不会向调用方的向量写入数据。
  if (!cmount->is_mounted())
      return -ENOTCONN;
  // iovcnt 是向量项数，各项容量由对应的 iov_len 给出。
  return cmount->get_client()->preadv(fd, iov, iovcnt, offset);
}

// 写入成功返回接收的字节数，缓存路径可在对象回写完成前返回。
extern "C" int ceph_write(struct ceph_mount_info *cmount, int fd, const char *buf,
			  int64_t size, int64_t offset)
{
  // 未挂载时不访问客户端的描述符表。
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // Client 在锁内按描述符取句柄，再由写路径检查打开模式、配额和写能力。
  // 启用对象缓存并持有缓冲或延迟写能力时，ObjectCacher 按布局拆分写入，直接写会屏蔽这两种能力。
  return cmount->get_client()->write(fd, buf, size, offset);
}

// 从多个内存区间按顺序向文件发起一次向量写。
extern "C" int ceph_pwritev(struct ceph_mount_info *cmount, int fd,
              const struct iovec *iov, int iovcnt, int64_t offset)
{
  // 先排除失效挂载，再将各段交给文件写入路径。
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 文件起点由 offset 指定，内存区间边界无需与条带边界对齐。
  return cmount->get_client()->pwritev(fd, iov, iovcnt, offset);
}

// 通过描述符把文件大小设为给定字节数。
extern "C" int ceph_ftruncate(struct ceph_mount_info *cmount, int fd, int64_t size)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 使用已打开节点并传入默认身份，避免重新解析可能已变化的路径。
  return cmount->get_client()->ftruncate(fd, size, cmount->default_perms);
}

// 同步指定文件并向调用方传播写回结果。
extern "C" int ceph_fsync(struct ceph_mount_info *cmount, int fd, int syncdataonly)
{
  // 未挂载时没有可同步的文件状态，直接返回连接错误。
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 仅同步数据时跳过额外的元数据等待，完整同步还会检查脏能力和未安全完成的请求。
  // 缓存路径等待回写时会暂时释放客户端锁，让完成处理能够推进，随后重新加锁检查结果。
  return cmount->get_client()->fsync(fd, syncdataonly);
}

// 对文件的指定字节区间执行空间分配或打洞等操作。
extern "C" int ceph_fallocate(struct ceph_mount_info *cmount, int fd, int mode,
	                      int64_t offset, int64_t length)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // mode 决定区间处理方式，length 是从 offset 开始的字节数。
  return cmount->get_client()->fallocate(fd, mode, offset, length);
}

// 切换打开文件的延迟一致性模式，调用方需确保客户端已存在。
extern "C" int ceph_lazyio(class ceph_mount_info *cmount,
                           int fd, int enable)
{
  // 此处直接交给 Client 查询描述符，没有先检查外层挂载状态。
  return (cmount->get_client()->lazyio(fd, enable));
}

// 请求传播延迟写入的数据，使其他客户端有机会读取更新。
extern "C" int ceph_lazyio_propagate(class ceph_mount_info *cmount,
                           int fd, int64_t offset, size_t count)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 当前实现对整个文件执行数据同步，未按传入范围裁剪，也未转交内部同步返回值。
  return (cmount->get_client()->lazyio_propagate(fd, offset, count));
}

// 同步延迟写入并尝试丢弃本地缓存，以便观察外部修改。
extern "C" int ceph_lazyio_synchronize(class ceph_mount_info *cmount,
                           int fd, int64_t offset, size_t count)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 当前 Client 先同步文件数据，释放缓存成功后再按打开身份刷新大小。
  return (cmount->get_client()->lazyio_synchronize(fd, offset, count));
}


// 对整个挂载发起同步，覆盖文件数据和未完成的元数据更新。
extern "C" int ceph_sync_fs(struct ceph_mount_info *cmount)
{
  // 只同步这个仍有效的挂载，其他挂载即使共用执行池也各自维护缓存。
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // Client 汇总缓存写回、能力刷新和元数据请求的等待工作。
  return cmount->get_client()->sync_fs();
}

// 通过已打开文件取得布局中单个条带单元的字节数。
extern "C" int ceph_get_file_stripe_unit(struct ceph_mount_info *cmount, int fh)
{
  file_layout_t l;
  int r;

  if (!cmount->is_mounted())
    return -ENOTCONN;
  // Client 在锁内查找描述符并复制 inode 布局，失效描述符返回错误。
  r = cmount->get_client()->fdescribe_layout(fh, &l);
  // 查询失败不能把局部布局的初值当作实际条带大小。
  if (r < 0)
    return r;
  return l.stripe_unit;
}

// 通过路径查询条带单元大小，结果以字节计。
extern "C" int ceph_get_path_stripe_unit(struct ceph_mount_info *cmount, const char *path)
{
  file_layout_t l;
  int r;

  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 以默认身份从工作目录解析路径，再读取目标节点的布局。
  r = cmount->get_client()->describe_layout(path, &l, cmount->default_perms);
  // 保留路径解析错误，成功后才取条带单元字段。
  if (r < 0)
    return r;
  return l.stripe_unit;
}

// 按文件描述符查询同一条带横跨的对象数。
extern "C" int ceph_get_file_stripe_count(struct ceph_mount_info *cmount, int fh)
{
  file_layout_t l;
  int r;

  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 从已打开节点复制布局，不需要重新取得路径。
  r = cmount->get_client()->fdescribe_layout(fh, &l);
  // 查找失败直接返回错误，成功时的计数与副本数无关。
  if (r < 0)
    return r;
  return l.stripe_count;
}

// 取得路径对应布局中轮转数据的对象数。
extern "C" int ceph_get_path_stripe_count(struct ceph_mount_info *cmount, const char *path)
{
  file_layout_t l;
  int r;

  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 用挂载身份遍历路径并复制该节点的布局。
  r = cmount->get_client()->describe_layout(path, &l, cmount->default_perms);
  // 路径无效时不返回局部布局中的零计数。
  if (r < 0)
    return r;
  return l.stripe_count;
}

// 查询已打开文件布局规定的单个对象大小上限。
extern "C" int ceph_get_file_object_size(struct ceph_mount_info *cmount, int fh)
{
  file_layout_t l;
  int r;

  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 从文件句柄关联的节点获取布局，避免根据文件总长估算。
  r = cmount->get_client()->fdescribe_layout(fh, &l);
  // 成功后返回布局字节数，失败则透传描述符错误。
  if (r < 0)
    return r;
  return l.object_size;
}

// 按路径取得数据对象的布局大小，单位为字节。
extern "C" int ceph_get_path_object_size(struct ceph_mount_info *cmount, const char *path)
{
  file_layout_t l;
  int r;

  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 路径查询使用挂载默认权限，布局来自解析出的 inode。
  r = cmount->get_client()->describe_layout(path, &l, cmount->default_perms);
  // 只有解析成功时 object_size 才代表该路径的配置。
  if (r < 0)
    return r;
  return l.object_size;
}

// 取得打开文件布局中指定的数据池编号。
extern "C" int ceph_get_file_pool(struct ceph_mount_info *cmount, int fh)
{
  file_layout_t l;
  int r;

  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 直接查询文件节点，可识别使用非默认池的文件。
  r = cmount->get_client()->fdescribe_layout(fh, &l);
  // 先检查布局查询状态再返回池编号。
  if (r < 0)
    return r;
  return l.pool_id;
}

// 按已挂载路径查询其数据池编号。
extern "C" int ceph_get_path_pool(struct ceph_mount_info *cmount, const char *path)
{
  file_layout_t l;
  int r;

  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 由 Client 按默认身份查找节点，不依赖预先打开文件。
  r = cmount->get_client()->describe_layout(path, &l, cmount->default_perms);
  // 查找失败返回负错误码，避免将错误用作池编号。
  if (r < 0)
    return r;
  return l.pool_id;
}

// 将文件布局中的数据池编号解析为池名，支持先查询长度。
extern "C" int ceph_get_file_pool_name(struct ceph_mount_info *cmount, int fh, char *buf, size_t len)
{
  file_layout_t l;
  int r;

  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 首先通过描述符确认文件实际使用的数据池。
  r = cmount->get_client()->fdescribe_layout(fh, &l);
  // 文件描述符失效时跳过池名查找。
  if (r < 0)
    return r;
  // 按当前 OSDMap 解析名称，池不存在时 Client 返回空串。
  string name = cmount->get_client()->get_pool_name(l.pool_id);
  // 容量为零只返回名称字节数，不访问输出缓冲区。
  if (len == 0)
    return name.length();
  // 小于名称长度时拒绝复制，不会交出截断的名称。
  if (name.length() > len)
    return -ERANGE;
  // 容量恰等于名称长度时不会写入结尾零字符。
  strncpy(buf, name.c_str(), len);
  return name.length();
}

// 直接按池编号查询名称，无需先打开文件。
extern "C" int ceph_get_pool_name(struct ceph_mount_info *cmount, int pool, char *buf, size_t len)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 查询当前映射中的池名，未找到时名称长度为零。
  string name = cmount->get_client()->get_pool_name(pool);
  // 零容量用于探测所需的名称字节数。
  if (len == 0)
    return name.length();
  // 容量不足则返回范围错误，调用方可扩大缓冲区重试。
  if (name.length() > len)
    return -ERANGE;
  // 如需以零结尾的字符串，应为名称多留一个字节。
  strncpy(buf, name.c_str(), len);
  return name.length();
}

// 从指定路径解析文件实际使用的数据池名称。
extern "C" int ceph_get_path_pool_name(struct ceph_mount_info *cmount, const char *path, char *buf, size_t len)
{
  file_layout_t l;
  int r;

  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 先用默认身份取得该节点布局，路径错误优先返回。
  r = cmount->get_client()->describe_layout(path, &l, cmount->default_perms);
  if (r < 0)
    return r;
  // 用布局中的池编号在当前映射里查找名称。
  string name = cmount->get_client()->get_pool_name(l.pool_id);
  // 不提供容量时只报告名称本身的长度。
  if (len == 0)
    return name.length();
  // 非零容量不足时不写入任何名称字节。
  if (name.length() > len)
    return -ERANGE;
  // 按容量复制，恰好装满时调用方需按返回长度读取。
  strncpy(buf, name.c_str(), len);
  return name.length();
}

// 查询文件系统的默认数据池名称，不依赖某一文件的布局。
extern "C" int ceph_get_default_data_pool_name(struct ceph_mount_info *cmount, char *buf, size_t len)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // Client 从 MDSMap 取得第一个数据池的编号。
  int64_t pool_id = cmount->get_client()->get_default_pool_id();
 
  // 再由 OSDMap 将编号转换为名称。
  string name = cmount->get_client()->get_pool_name(pool_id);
  // 零容量查询得到的长度不含结尾零字符。
  if (len == 0)
    return name.length();
  // 名称放不下时报告范围错误。
  if (name.length() > len)
    return -ERANGE;
  // 只有容量大于名称长度时副本才含终止符。
  strncpy(buf, name.c_str(), len);
  return name.length(); 
}

// 一次取得已打开文件的布局，调用方可以只选取其中几个字段。
extern "C" int ceph_get_file_layout(struct ceph_mount_info *cmount, int fh, int *stripe_unit, int *stripe_count, int *object_size, int *pg_pool)
{
  file_layout_t l;
  int r;

  // 先确认挂载仍有效，才能访问所属客户端的文件表。
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 在同一份 inode 布局副本上读取各字段，避免分次查询。
  r = cmount->get_client()->fdescribe_layout(fh, &l);
  // 获取失败时所有输出参数保持原值。
  if (r < 0)
    return r;
  // 非空指针接收每次在一个对象内连续分配的条带单元字节数。
  if (stripe_unit)
    *stripe_unit = l.stripe_unit;
  // 返回同组轮转的对象数，决定条带单元如何横向分布。
  if (stripe_count)
    *stripe_count = l.stripe_count;
  // 对象大小以字节计，配合条带单元大小可算出每对象容纳的单元数。
  if (object_size)
    *object_size = l.object_size;
  // 输出数据池编号，具体 PG 还取决于对象标识。
  if (pg_pool)
    *pg_pool = l.pool_id;
  return 0;
}

// 按路径一次查询布局，将所选字段写入各自的输出指针。
extern "C" int ceph_get_path_layout(struct ceph_mount_info *cmount, const char *path, int *stripe_unit, int *stripe_count, int *object_size, int *pg_pool)
{
  file_layout_t l;
  int r;

  // 挂载失效时没有可供相对路径解析的工作目录。
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 按默认身份完成路径解析后取得布局副本。
  r = cmount->get_client()->describe_layout(path, &l, cmount->default_perms);
  // 在触碰调用方输出前先排除路径查找失败。
  if (r < 0)
    return r;
  // 需要单元大小时输出条带单元的字节长度。
  if (stripe_unit)
    *stripe_unit = l.stripe_unit;
  // 需要轮转宽度时输出对象组内的对象数。
  if (stripe_count)
    *stripe_count = l.stripe_count;
  // 按需返回布局规定的对象容量，末尾对象可以没有写满。
  if (object_size)
    *object_size = l.object_size;
  // 仅在请求时写入该节点使用的数据池编号。
  if (pg_pool)
    *pg_pool = l.pool_id;
  return 0;
}

// 通过文件所在池查询配置的池大小。
extern "C" int ceph_get_file_replication(struct ceph_mount_info *cmount, int fh)
{
  file_layout_t l;
  int r;

  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 从文件描述符取实际布局，不能假定文件一定在默认池。
  r = cmount->get_client()->fdescribe_layout(fh, &l);
  // 找不到文件时无需查询池配置。
  if (r < 0)
    return r;
  // Client 读取池的 size 配置，池已不存在则返回错误。
  int rep = cmount->get_client()->get_pool_replication(l.pool_id);
  return rep;
}

// 按路径定位数据池并查询池配置中的冗余规模。
extern "C" int ceph_get_path_replication(struct ceph_mount_info *cmount, const char *path)
{
  file_layout_t l;
  int r;

  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 使用挂载身份取得路径目标的布局。
  r = cmount->get_client()->describe_layout(path, &l, cmount->default_perms);
  // 解析失败时不向 OSDMap 查询未知池。
  if (r < 0)
    return r;
  // 这里返回池的配置值，不能据此判断当前有多少健康副本。
  int rep = cmount->get_client()->get_pool_replication(l.pool_id);
  return rep;
}

// 旧接口已不能更改默认条带单元大小，固定返回不支持。
extern "C" int ceph_set_default_file_stripe_unit(struct ceph_mount_info *cmount,
						 int stripe)
{
  // this option no longer exists
  return -EOPNOTSUPP;
}

// 保留旧条带计数接口，传入的对象数不会改变布局。
extern "C" int ceph_set_default_file_stripe_count(struct ceph_mount_info *cmount,
						  int count)
{
  // this option no longer exists
  return -EOPNOTSUPP;
}

// 默认对象大小设置已停用，调用不会修改任何文件。
extern "C" int ceph_set_default_object_size(struct ceph_mount_info *cmount, int size)
{
  // this option no longer exists
  return -EOPNOTSUPP;
}

// 文件级默认副本配置已移除，此调用不会改动池配置。
extern "C" int ceph_set_default_file_replication(struct ceph_mount_info *cmount,
						 int replication)
{
  // this option no longer exists
  return -EOPNOTSUPP;
}

// 旧的首选放置组接口始终失败，不影响后续对象定位。
extern "C" int ceph_set_default_preferred_pg(struct ceph_mount_info *cmount, int osd)
{
  // this option no longer exists
  return -EOPNOTSUPP;
}

// 查询指定文件偏移所在对象的当前承载 OSD，并可取得条带单元剩余长度。
extern "C" int ceph_get_file_extent_osds(struct ceph_mount_info *cmount, int fh,
    int64_t offset, int64_t *length, int *osds, int nosds)
{
  // 数组容量按 OSD 个数计算，负值在挂载检查前即被拒绝。
  if (nosds < 0)
    return -EINVAL;

  // 只有挂载有效时才能从文件描述符取布局。
  if (!cmount->is_mounted())
    return -ENOTCONN;

  vector<int> vosds;
  // Client 先用 Striper 映射一个字节，再用 Objecter 的 OSDMap 查询该 PG 的实际承载集合。
  // 这里只查询放置位置，不发起对象读取，也不根据文件末尾裁剪条带剩余长度。
  int ret = cmount->get_client()->get_file_extent_osds(fh, offset, length, vosds);
  // 描述符无效或承载集合为空时直接传回错误。
  if (ret < 0)
    return ret;

  // 零容量只探测数量，若提供 length 仍会得到当前条带单元的剩余字节数。
  if (!nosds)
    return vosds.size();

  // 两次查询间承载集合可能扩大，空间不足时不写数组，调用方可重新探测数量。
  if ((int)vosds.size() > nosds)
    return -ERANGE;

  // 按当前映射的顺序逐个导出 OSD 编号。
  for (int i = 0; i < (int)vosds.size(); i++)
    osds[i] = vosds[i];

  return vosds.size();
}

// 将 OSD 的 CRUSH 层级位置编码为连续的类型和名称字符串对。
extern "C" int ceph_get_osd_crush_location(struct ceph_mount_info *cmount,
    int osd, char *path, size_t len)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;

  // 只查长度时允许空指针，非零容量必须有存储。
  if (!path && len)
    return -EINVAL;

  vector<pair<string, string> > loc;
  // 从客户端当前映射取得有序的层级位置，查询失败直接返回。
  int ret = cmount->get_client()->get_osd_crush_location(osd, loc);
  if (ret)
    return ret;

  // needed 累加完整结果大小，cur 只推进已写入的字节数。
  size_t needed = 0;
  size_t cur = 0;
  vector<pair<string, string> >::iterator it;
  // 每层先写类型再写名称，保留映射给出的顺序。
  for (it = loc.begin(); it != loc.end(); ++it) {
    string& type = it->first;
    string& name = it->second;
    // 两个字符串各占一个额外的终止字节。
    needed += type.size() + name.size() + 2;
    // 当前层能完整放入才复制，放不下时仍继续统计后续层级。
    if (needed <= len) {
      if (path)
	strcpy(path + cur, type.c_str());
      // 跳过类型的终止符后才是名称的起始位置。
      cur += type.size() + 1;
      if (path)
	strcpy(path + cur, name.c_str());
      // 下一对紧跟在名称的零字符之后。
      cur += name.size() + 1;
    }
  }

  // 零容量返回含所有终止符的总字节数。
  if (len == 0)
    return needed;

  // 报告容量不足时缓冲区可能已经包含前几层的完整记录。
  if (needed > len)
    return -ERANGE;

  return needed;
}

// 将指定 OSD 的地址转换为套接字地址结构。
extern "C" int ceph_get_osd_addr(struct ceph_mount_info *cmount, int osd,
    struct sockaddr_storage *addr)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;

  // 单地址查询要求提供有效输出位置。
  if (!addr)
    return -EINVAL;

  entity_addr_t address;
  // 在当前映射中查找地址，失败时不修改调用方存储。
  int ret = cmount->get_client()->get_osd_addr(osd, address);
  if (ret < 0)
    return ret;

  // 将内部地址复制到可容纳不同地址族的结构中。
  *addr = address.get_sockaddr_storage();

  return 0;
}

// 查询覆盖文件指定偏移的条带所对应的 OSD 地址列表。
extern "C" int ceph_get_file_stripe_address(struct ceph_mount_info *cmount, int fh,
					    int64_t offset, struct sockaddr_storage *addr, int naddr)
{
  vector<entity_addr_t> address;
  unsigned i;
  int r;

  // 地址容量以记录数计，负容量直接报错。
  if (naddr < 0)
    return -EINVAL;

  if (!cmount->is_mounted())
    return -ENOTCONN;

  // Client 映射偏移处的一个字节，按实际承载 OSD 的顺序取各自首地址。
  r = cmount->get_client()->get_file_stripe_address(fh, offset, address);
  // 对象定位或地址查询出错时不进入复制循环。
  if (r < 0)
    return r;

  // 最多转换调用方能容纳的地址数，零容量不访问数组。
  for (i = 0; i < (unsigned)naddr && i < address.size(); i++)
    addr[i] = address[i].get_sockaddr_storage();

  /* naddr == 0: drop through and return actual size */
  // 非零容量不足时已写入前缀，返回范围错误提示需要更大数组。
  if (naddr && (address.size() > (unsigned)naddr))
    return -ERANGE;

  return address.size();
}

// 为已挂载客户端切换就近读偏好。
extern "C" int ceph_localize_reads(struct ceph_mount_info *cmount, int val)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // 零值只清除就近读标志，保留其余文件访问选项。
  if (!val)
    // 客户端持锁更新 Objecter 的全局操作标志，作用范围不限于一个文件。
    cmount->get_client()->clear_filer_flags(CEPH_OSD_FLAG_LOCALIZE_READS);
  else
    // 非零值启用就近读提示，不能保证本机存在可用副本。
    cmount->get_client()->set_filer_flags(CEPH_OSD_FLAG_LOCALIZE_READS);
  return 0;
}

// 借出挂载持有的上下文，未在此处增加引用。
extern "C" CephContext *ceph_get_mount_context(struct ceph_mount_info *cmount)
{
  return cmount->get_ceph_context();
}

extern "C" int ceph_debug_get_fd_caps(struct ceph_mount_info *cmount, int fd)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  return cmount->get_client()->get_caps_issued(fd);
}

extern "C" int ceph_debug_get_file_caps(struct ceph_mount_info *cmount, const char *path)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  return cmount->get_client()->get_caps_issued(path, cmount->default_perms);
}

// 已挂载时返回条带单元的最小粒度常量，单位为字节。
extern "C" int ceph_get_stripe_unit_granularity(struct ceph_mount_info *cmount)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  return CEPH_MIN_STRIPE_UNIT;
}

// 按名称查找池编号并将结果限制在 C 接口的有符号整数范围内。
extern "C" int ceph_get_pool_id(struct ceph_mount_info *cmount, const char *pool_name)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;

  // 空指针和空名称都不能用于查池。
  if (!pool_name || !pool_name[0])
    return -EINVAL;

  /* negative range reserved for errors */
  // 先保留映射返回的完整宽度，避免过早窄化丢失高位。
  int64_t pool_id = cmount->get_client()->get_pool_id(pool_name);
  // 超过正整数上限时返回范围错误，避免截断成负错误码。
  if (pool_id > 0x7fffffff)
    return -ERANGE;

  /* get_pool_id error codes fit in int */
  return (int)pool_id;
}

// 直接按池编号查询配置的 size，池不存在时由 Client 返回错误。
extern "C" int ceph_get_pool_replication(struct ceph_mount_info *cmount,
					 int pool_id)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  return cmount->get_client()->get_pool_replication(pool_id);
}
/* Low-level exports */

// 取得挂载根的低层引用，调用前必须已经建立根节点。
extern "C" int ceph_ll_lookup_root(struct ceph_mount_info *cmount,
                  Inode **parent)
{
  // Client 在锁内为根增加引用，此处没有高层接口的挂载检查。
  *parent = cmount->get_client()->get_root();
  // 返回非空指针表示查找成功，空结果在本层映射为地址错误。
  if (*parent)
    return 0;
  return -EFAULT;
}

// 仅在客户端缓存中按 inode 号和快照号查找，未命中返回空指针。
extern "C" struct Inode *ceph_ll_get_inode(class ceph_mount_info *cmount,
					   vinodeno_t vino)
{
  // 命中时 Client 在释放缓存锁前增加低层引用。
  return (cmount->get_client())->ll_get_inode(vino);
}


// 按带快照身份的节点编号查找，允许缓存未命中时继续向服务端查询。
extern "C" int ceph_ll_lookup_vino(
    struct ceph_mount_info *cmount,
    vinodeno_t vino,
    Inode **inode)
{
  // 使用挂载默认身份补查，快照目录还需从对应的普通目录恢复。
  return (cmount->get_client())->ll_lookup_vino(vino, cmount->default_perms, inode);
}

// 以非快照版本查找普通 inode 号，复用带快照编号的查找流程。
/**
 * Populates the client cache with the requested inode, and its
 * parent dentry.
 */
extern "C" int ceph_ll_lookup_inode(
    struct ceph_mount_info *cmount,
    struct inodeno_t ino,
    Inode **inode)
{
  // 缺失的节点信息由 Client 以默认身份查询。
  return (cmount->get_client())->ll_lookup_inode(ino, cmount->default_perms, inode);
}

// 按父节点和名称查找目录项，成功时取得低层引用和请求的属性。
extern "C" int ceph_ll_lookup(struct ceph_mount_info *cmount,
			      Inode *parent, const char *name, Inode **out,
			      struct ceph_statx *stx, unsigned want,
			      unsigned flags, const UserPerm *perms)
{
  // 未知查询标志直接报错，避免改变路径查找语义。
  if (flags & ~CEPH_REQ_FLAG_MASK)
    return -EINVAL;
  // Client 按配置检查父目录查找权限，使用本次身份且不跟随末端符号链接。
  return (cmount->get_client())->ll_lookupx(parent, name, out, stx, want,
					    flags, *perms);
}

// 为调用方需要继续持有的 inode 增加一次低层引用。
extern "C" void ceph_ll_get(class ceph_mount_info *cmount, Inode *in)
{
  cmount->get_client()->ll_get(in);
}

// 归还一次低层引用，返回值沿用 Client 的布尔结果。
extern "C" int ceph_ll_put(class ceph_mount_info *cmount, Inode *in)
{
  // 底层等价于遗忘一次引用，真值不能据此推断节点已从缓存销毁。
  return (cmount->get_client()->ll_put(in));
}

// 一次归还多次查找积累的低层引用。
extern "C" int ceph_ll_forget(class ceph_mount_info *cmount, Inode *in,
			      int count)
{
  // Client 在锁内按现有计数扣减，根节点等特殊情况会跳过扣减。
  return (cmount->get_client()->ll_forget(in, count));
}

// 以请求身份遍历整条路径，取得终点节点和指定属性。
extern "C" int ceph_ll_walk(struct ceph_mount_info *cmount, const char* name, Inode **i,
		 struct ceph_statx *stx, unsigned int want, unsigned int flags,
		 const UserPerm *perms)
{
  // 遍历前排除不支持的路径与属性查询标志。
  if (flags & ~CEPH_REQ_FLAG_MASK)
    return -EINVAL;
  // 传入调用方的身份和字段选择，避免套用挂载默认身份。
  return(cmount->get_client()->ll_walk(name, i, stx, want, flags, *perms));
}

// 直接查询已有 inode 的扩展状态。
extern "C" int ceph_ll_getattr(class ceph_mount_info *cmount,
			       Inode *in, struct ceph_statx *stx,
			       unsigned int want, unsigned int flags,
			       const UserPerm *perms)
{
  // 请求控制位必须落在允许范围内。
  if (flags & ~CEPH_REQ_FLAG_MASK)
    return -EINVAL;
  // Client 将字段需求换算为所需能力，再按显式身份获取属性。
  return (cmount->get_client()->ll_getattrx(in, stx, want, flags, *perms));
}

// 以本次请求的身份修改已有节点，mask 指定从 stx 取哪些字段。
extern "C" int ceph_ll_setattr(class ceph_mount_info *cmount,
			       Inode *in, struct ceph_statx *stx,
			       int mask, const UserPerm *perms)
{
  return (cmount->get_client()->ll_setattrx(in, stx, mask, *perms));
}

// 按节点和访问标志打开文件，输出供低层读写使用的 Fh。
extern "C" int ceph_ll_open(class ceph_mount_info *cmount, Inode *in,
			    int flags, Fh **fh, const UserPerm *perms)
{
  // 打开阶段传入请求身份，后续数据操作直接使用句柄。
  return (cmount->get_client()->ll_open(in, flags, fh, *perms));
}

// 将低层读取结果从分段缓冲区复制到调用方的连续内存。
extern "C" int ceph_ll_read(class ceph_mount_info *cmount, Fh* filehandle,
			    int64_t off, uint64_t len, char* buf)
{
  bufferlist bl;
  int r = 0;

  // 先让 Client 按文件字节偏移和长度完成读取。
  r = cmount->get_client()->ll_read(filehandle, off, len, &bl);
  // 负错误码直接返回，避免将失败误报为零字节读取。
  if (r >= 0)
    {
      // 短读时只复制实际返回的字节，并将其长度作为结果。
      bl.begin().copy(bl.length(), buf);
      r = bl.length();
    }
  return r;
}

// 直接按对象编号和对象内偏移读取，绕过普通文件偏移的条带拆分。
extern "C" int ceph_ll_read_block(class ceph_mount_info *cmount,
				  Inode *in, uint64_t blockid,
				  char* buf, uint64_t offset,
				  uint64_t length,
				  struct ceph_file_layout* layout)
{
  // 局部布局默认池编号为负一，此处没有导入调用方提供的旧布局。
  file_layout_t l;
  // Client 使用该局部布局的池编号向 Objecter 提交读并等待结果。
  int r = (cmount->get_client()->ll_read_block(in, blockid, buf, offset,
					       length, &l));
  // 无论读取成败都将局部布局写回旧结构，不能据此确认实际文件布局。
  l.to_legacy(layout);
  return r;
}

// 以对象编号、对象内字节区间和快照序列直接发起块写。
extern "C" int ceph_ll_write_block(class ceph_mount_info *cmount,
				   Inode *in, uint64_t blockid,
				   char *buf, uint64_t offset,
				   uint64_t length,
				   struct ceph_file_layout *layout,
				   uint64_t snapseq, uint32_t sync)
{
  // 此处也只构造默认布局，传入的旧结构没有用于选择数据池。
  file_layout_t l;
  // 当前 Client 即使收到零值 sync 也会等待对象写完成，零长度请求会被拒绝。
  int r = (cmount->get_client()->ll_write_block(in, blockid, buf, offset,
						length, &l, snapseq, sync));
  // 转换方向是从局部布局写回调用方，写入结果仍由返回码给出。
  l.to_legacy(layout);
  return r;
}

// 转交块提交请求，当前 Client 实现直接返回零，未建立额外写入屏障。
extern "C" int ceph_ll_commit_blocks(class ceph_mount_info *cmount,
				     Inode *in, uint64_t offset,
				     uint64_t range)
{
  return (cmount->get_client()->ll_commit_blocks(in, offset, range));
}

// 对打开句柄执行同步，非零 syncdataonly 只要求数据同步。
extern "C" int ceph_ll_fsync(class ceph_mount_info *cmount,
			     Fh *fh, int syncdataonly)
{
  return (cmount->get_client()->ll_fsync(fh, syncdataonly));
}

// 直接按 inode 同步，调用方无需另行打开文件。
extern "C" int ceph_ll_sync_inode(class ceph_mount_info *cmount,
			     Inode *in, int syncdataonly)
{
  return (cmount->get_client()->ll_sync_inode(in, syncdataonly));
}

// 按低层句柄处理指定字节范围的空间操作，模式决定具体行为。
extern "C" int ceph_ll_fallocate(class ceph_mount_info *cmount, Fh *fh,
				 int mode, int64_t offset, int64_t length)
{
  return cmount->get_client()->ll_fallocate(fh, mode, offset, length);
}

// 按 whence 指定的基准调整低层句柄位置并返回新偏移。
extern "C" off_t ceph_ll_lseek(class ceph_mount_info *cmount,
				Fh *fh, off_t offset, int whence)
{
  return (cmount->get_client()->ll_lseek(fh, offset, whence));
}

// 将连续内存写入低层文件句柄，按返回值判断实际写入量。
extern "C" int ceph_ll_write(class ceph_mount_info *cmount,
			     Fh *fh, int64_t off, uint64_t len,
			     const char *data)
{
  // 文件偏移仍由 Client 解释，普通文件写可经过对象缓存。
  return (cmount->get_client()->ll_write(fh, off, len, data));
}

// 同步向量读会校验句柄并按顺序填充各段内存。
extern "C" int64_t ceph_ll_readv(class ceph_mount_info *cmount,
				 struct Fh *fh, const struct iovec *iov,
				 int iovcnt, int64_t off)
{
  return (cmount->get_client()->ll_readv(fh, iov, iovcnt, off));
}

// 同步向量写直接返回字节数或错误，iovcnt 表示内存段数。
extern "C" int64_t ceph_ll_writev(class ceph_mount_info *cmount,
				  struct Fh *fh, const struct iovec *iov,
				  int iovcnt, int64_t off)
{
  return (cmount->get_client()->ll_writev(fh, iov, iovcnt, off));
}

// 将 Client 的一次完成通知转换为调用方提供的 C 异步回调。
class LL_Onfinish : public Context {
public:
  // 只保存请求指针，调用方须维持请求和所用缓冲区到完成通知。
  LL_Onfinish(struct ceph_ll_io_info *io_info)
    : io_info(io_info) {}
  // 暂存异步读返回的分段数据，与完成对象共同存活。
  bufferlist bl;
private:
  // 借用原请求以访问方向、向量、结果槽及通知函数。
  struct ceph_ll_io_info *io_info;
  // 完成时先交付有效读数据，再发布结果并通知调用方。
  void finish(int r) override {
    // 写操作、零字节读取和负错误码都不需要向读缓冲区复制。
    if (!io_info->write && r > 0) {
      // 仅按实际读取的 r 字节分散复制，保留短读后未覆盖的区域。
      copy_bufferlist_to_iovec(io_info->iov, io_info->iovcnt, &bl, r);
    }
    // 在进入用户回调之前写入最终字节数或错误码。
    io_info->result = r;
    // 回调可能立即释放请求，返回后 Context 的完成流程会销毁本完成对象。
    io_info->callback(io_info);
  }
};

// 发起非阻塞节点同步，最终结果经请求回调交付。
extern "C" int64_t ceph_ll_nonblocking_fsync(class ceph_mount_info *cmount,
					     Inode *in, struct ceph_ll_io_info *io_info)
{
  // 为本次同步单独分配完成对象，由 Client 的完成路径接管。
  LL_Onfinish *onfinish = new LL_Onfinish(io_info);

  // Client 启动同步状态机后返回零，不能用该值判断写回结果。
  return (cmount->get_client()->nonblocking_fsync(
	                in, io_info->syncdataonly, onfinish));
}

// 通过同一入口提交异步向量读写，并可要求后续同步。
extern "C" int64_t ceph_ll_nonblocking_readv_writev(class ceph_mount_info *cmount,
						    struct ceph_ll_io_info *io_info)
{
  // 将读结果容器放在完成对象中，避免提交函数退出后丢失存储。
  // write 选择读写方向，fsync 请求追加同步，syncdataonly 限定同步范围。
  LL_Onfinish *onfinish = new LL_Onfinish(io_info);

  // Client 在锁内验证句柄，失效时先解锁再回调错误，随后重新加锁并返回零。
  return (cmount->get_client()->ll_preadv_pwritev(
			io_info->fh, io_info->iov, io_info->iovcnt,
			io_info->off, io_info->write, onfinish, &onfinish->bl,
			io_info->fsync, io_info->syncdataonly));
}

// 释放低层打开句柄，独立取得的节点引用仍需单独归还。
extern "C" int ceph_ll_close(class ceph_mount_info *cmount, Fh* fh)
{
  return (cmount->get_client()->ll_release(fh));
}

// 在父目录下创建并打开文件，允许同时取得节点、句柄和属性。
extern "C" int ceph_ll_create(class ceph_mount_info *cmount,
			      Inode *parent, const char *name, mode_t mode,
			      int oflags, Inode **outp, Fh **fhp,
			      struct ceph_statx *stx, unsigned want,
			      unsigned lflags, const UserPerm *perms)
{
  // 这里检查查询标志 lflags，文件打开标志 oflags 由 Client 解释。
  if (lflags & ~CEPH_REQ_FLAG_MASK)
    return -EINVAL;
  // 请求输出节点时 Client 会为它另取引用，和打开句柄分别释放。
  return (cmount->get_client())->ll_createx(parent, name, mode, oflags, outp,
					    fhp, stx, want, lflags, *perms);
}

// 在指定父节点下按类型、权限和设备号创建节点。
extern "C" int ceph_ll_mknod(class ceph_mount_info *cmount, Inode *parent,
			     const char *name, mode_t mode, dev_t rdev,
			     Inode **out, struct ceph_statx *stx,
			     unsigned want, unsigned flags,
			     const UserPerm *perms)
{
  // 在创建前拒绝未知属性请求位，避免产生部分副作用。
  if (flags & ~CEPH_REQ_FLAG_MASK)
    return -EINVAL;
  // 创建身份取自本次请求，并按 want 填充新节点状态。
  return (cmount->get_client())->ll_mknodx(parent, name, mode, rdev,
					   out, stx, want, flags, *perms);
}

// 通过父节点和名称建立目录并返回指定的属性。
extern "C" int ceph_ll_mkdir(class ceph_mount_info *cmount, Inode *parent,
			     const char *name, mode_t mode, Inode **out,
			     struct ceph_statx *stx, unsigned want,
			     unsigned flags, const UserPerm *perms)
{
  // 先检查查询标志，非法请求不会创建目录。
  if (flags & ~CEPH_REQ_FLAG_MASK)
    return -EINVAL;
  // 由 Client 按显式身份执行创建，mode 只描述新目录模式。
  return cmount->get_client()->ll_mkdirx(parent, name, mode, out, stx, want,
					 flags, *perms);
}

// 在新父目录下为已有 inode 创建硬链接，保留原节点身份。
extern "C" int ceph_ll_link(class ceph_mount_info *cmount,
			    Inode *in, Inode *newparent,
			    const char *name, const UserPerm *perms)
{
  return cmount->get_client()->ll_link(in, newparent, name, *perms);
}

// 从目录 inode 创建可供遍历的低层目录流。
extern "C" int ceph_ll_opendir(class ceph_mount_info *cmount,
			       Inode *in,
			       struct ceph_dir_result **dirpp,
			       const UserPerm *perms)
{
  // 此入口固定请求只读打开，并将目录流交回 C 调用方。
  return (cmount->get_client()->ll_opendir(in, O_RDONLY, (dir_result_t**) dirpp,
					   *perms));
}

// 归还低层目录流及其持有的资源，指针随后失效。
extern "C" int ceph_ll_releasedir(class ceph_mount_info *cmount,
				  ceph_dir_result *dir)
{
  return cmount->get_client()->ll_releasedir(reinterpret_cast<dir_result_t*>(dir));
}

// 用两组父节点和名称指定重命名的源与目标。
extern "C" int ceph_ll_rename(class ceph_mount_info *cmount,
			      Inode *parent, const char *name,
			      Inode *newparent, const char *newname,
			      const UserPerm *perms)
{
  // 两端共用同一个请求身份，允许在不同父目录间移动。
  return cmount->get_client()->ll_rename(parent, name, newparent,
					 newname, *perms);
}

// 从父目录 in 下移除指定名称，调用方提供删除身份。
extern "C" int ceph_ll_unlink(class ceph_mount_info *cmount, Inode *in,
			      const char *name, const UserPerm *perms)
{
  return cmount->get_client()->ll_unlink(in, name, *perms);
}

// 按节点查询文件系统统计，此低层接口使用挂载默认身份。
extern "C" int ceph_ll_statfs(class ceph_mount_info *cmount,
			      Inode *in, struct statvfs *stbuf)
{
  return (cmount->get_client()->ll_statfs(in, stbuf, cmount->default_perms));
}

// 以显式身份读取链接节点的目标文本，缓冲区容量按字节计。
extern "C" int ceph_ll_readlink(class ceph_mount_info *cmount, Inode *in,
				char *buf, size_t bufsiz,
				const UserPerm *perms)
{
  return cmount->get_client()->ll_readlink(in, buf, bufsiz, *perms);
}

// 在父目录下创建符号链接并按需取得链接节点的状态。
extern "C" int ceph_ll_symlink(class ceph_mount_info *cmount,
			       Inode *in, const char *name,
			       const char *value, Inode **out,
			       struct ceph_statx *stx, unsigned want,
			       unsigned flags, const UserPerm *perms)
{
  // 在改动目录前验证属性请求标志。
  if (flags & ~CEPH_REQ_FLAG_MASK)
    return -EINVAL;
  // name 是新目录项名称，value 是链接中保存的目标。
  return (cmount->get_client()->ll_symlinkx(in, name, value, out, stx, want,
					    flags, *perms));
}

// 按父节点和子目录名移除目录，权限身份由请求传入。
extern "C" int ceph_ll_rmdir(class ceph_mount_info *cmount,
			     Inode *in, const char *name,
			     const UserPerm *perms)
{
  return cmount->get_client()->ll_rmdir(in, name, *perms);
}

// 读取指定 inode 的命名扩展属性，返回值表示字节数或错误。
extern "C" int ceph_ll_getxattr(class ceph_mount_info *cmount,
				Inode *in, const char *name, void *value,
				size_t size, const UserPerm *perms)
{
  return (cmount->get_client()->ll_getxattr(in, name, value, size, *perms));
}

// 列出节点扩展属性名，状态码和列表长度分开返回。
extern "C" int ceph_ll_listxattr(struct ceph_mount_info *cmount,
                              Inode *in, char *list,
                              size_t buf_size, size_t *list_size,
			      const UserPerm *perms)
{
  // Client 的非负返回值表示列表字节数，负值表示查询失败。
  int res = cmount->get_client()->ll_listxattr(in, list, buf_size, *perms);
  // 成功才写入长度并转为零状态，失败时保留调用方原有长度。
  if (res >= 0) {
    *list_size = (size_t)res;
    return 0;
  }
  return res;
}

// 以请求身份写入指定字节数的扩展属性值，标志控制创建或替换。
extern "C" int ceph_ll_setxattr(class ceph_mount_info *cmount,
				Inode *in, const char *name,
				const void *value, size_t size,
				int flags, const UserPerm *perms)
{
  return (cmount->get_client()->ll_setxattr(in, name, value, size, flags, *perms));
}

// 直接从节点移除指定名称的扩展属性，无需再次解析路径。
extern "C" int ceph_ll_removexattr(class ceph_mount_info *cmount,
				   Inode *in, const char *name,
				   const UserPerm *perms)
{
  return (cmount->get_client()->ll_removexattr(in, name, *perms));
}

// 用低层文件句柄探测区间锁冲突，所有者标识用于区分自身的锁。
extern "C" int ceph_ll_getlk(struct ceph_mount_info *cmount,
			     Fh *fh, struct flock *fl, uint64_t owner)
{
  return (cmount->get_client()->ll_getlk(fh, fl, owner));
}

// 为给定所有者更新区间锁，sleep 控制发生冲突时能否等待。
extern "C" int ceph_ll_setlk(struct ceph_mount_info *cmount,
			     Fh *fh, struct flock *fl, uint64_t owner,
			     int sleep)
{
  return (cmount->get_client()->ll_setlk(fh, fl, owner, sleep));
}

// 在低层句柄上执行整文件锁操作，锁归属由 owner 指定。
extern "C" int ceph_ll_flock(struct ceph_mount_info *cmount,
			     Fh *fh, int operation, uint64_t owner)
{
  return (cmount->get_client()->ll_flock(fh, operation, owner));
}

// 切换低层句柄的延迟一致性模式，后续读写按该模式申请能力。
extern "C" int ceph_ll_lazyio(class ceph_mount_info *cmount,
			      Fh *fh, int enable)
{
  return (cmount->get_client()->ll_lazyio(fh, enable));
}

// 申请或归还文件委托，并向 Client 提供召回函数及其私有数据。
extern "C" int ceph_ll_delegation(struct ceph_mount_info *cmount, Fh *fh,
				  unsigned cmd, ceph_deleg_cb_t cb, void *priv)
{
  return (cmount->get_client()->ll_delegation(fh, cmd, cb, priv));
}

// 直接读取节点布局中的条带单元字节数。
extern "C" uint32_t ceph_ll_stripe_unit(class ceph_mount_info *cmount,
					Inode *in)
{
  return (cmount->get_client()->ll_stripe_unit(in));
}

// 取得节点当前布局并导出为旧版 C 结构。
extern "C" uint32_t ceph_ll_file_layout(class ceph_mount_info *cmount,
					Inode *in,
					struct ceph_file_layout *layout)
{
  file_layout_t l;
  // Client 在锁内复制 inode 的实际布局。
  int r = (cmount->get_client()->ll_file_layout(in, &l));
  // 旧格式只承载可表示的布局字段，不包含数据池命名空间。
  l.to_legacy(layout);
  return r;
}

// 从节点所属快照域读取序列号，用于标识快照上下文的进度。
uint64_t ceph_ll_snap_seq(class ceph_mount_info *cmount, Inode *in)
{
  return (cmount->get_client()->ll_snap_seq(in));
}

// 按条带块号查询主 OSD，底层计算要求有效的非零布局参数。
extern "C" int ceph_ll_get_stripe_osd(class ceph_mount_info *cmount,
				      Inode *in, uint64_t blockno,
				      struct ceph_file_layout* layout)
{
  // 默认布局的条带单元为零，这里没有先从 inode 或旧结构填充布局。
  file_layout_t l;
  // Client 会以该条带单元作除数，此路径存在除零风险。
  int r = (cmount->get_client()->ll_get_stripe_osd(in, blockno, &l));
  // 若调用返回，才会将局部布局转换到旧结构。
  l.to_legacy(layout);
  return r;
}

// 查询当前 OSDMap 中的 OSD 数量，不代表某个文件的承载集合。
extern "C" int ceph_ll_num_osds(class ceph_mount_info *cmount)
{
  return (cmount->get_client()->ll_num_osds());
}

// 取得指定 OSD 首地址的 IPv4 主机字节序数值，找不到时返回负值。
extern "C" int ceph_ll_osdaddr(class ceph_mount_info *cmount,
			       int osd, uint32_t *addr)
{
  return (cmount->get_client()->ll_osdaddr(osd, addr));
}

// 用块号对单对象容纳的条带单元数取余，再换算为对象内字节偏移。
extern "C" uint64_t ceph_ll_get_internal_offset(class ceph_mount_info *cmount,
						Inode *in,
						uint64_t blockno)
{
  return (cmount->get_client()->ll_get_internal_offset(in, blockno));
}

// 释放库交给调用方的独立内存副本，允许传空指针。
extern "C" void ceph_buffer_free(char *buf)
{
  if (buf) {
    free(buf);
  }
}

// 从 MDSMap 取得会话自动关闭秒数，供调用方安排能力归还。
extern "C" uint32_t ceph_get_cap_return_timeout(class ceph_mount_info *cmount)
{
  // 未挂载时用零表示无法取得超时值。
  if (!cmount->is_mounted())
    return 0;
  return cmount->get_client()->mdsmap->get_session_autoclose().sec();
}

// 为已挂载客户端设置委托召回超时，单位为秒。
extern "C" int ceph_set_deleg_timeout(class ceph_mount_info *cmount, uint32_t timeout)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // Client 拒绝大于或等于会话自动关闭时限的设置。
  return cmount->get_client()->set_deleg_timeout(timeout);
}

// 初始化后、挂载前将会话超时写入客户端元数据，零表示无限期。
extern "C" void ceph_set_session_timeout(class ceph_mount_info *cmount, unsigned timeout)
{
  cmount->get_client()->set_session_timeout(timeout);
}

// 在初始化后、挂载前设置非空客户端标识，Client 会关闭原有会话。
extern "C" void ceph_set_uuid(class ceph_mount_info *cmount, const char *uuid)
{
  // 先将 C 字符串复制为客户端元数据可用的标识值。
  cmount->get_client()->set_uuid(std::string(uuid));
}

// 在挂载前为指定文件系统启动旧会话回收。
extern "C" int ceph_start_reclaim(class ceph_mount_info *cmount,
				  const char *uuid, unsigned flags)
{
  // 回收依赖已初始化的客户端，但不要求先挂载目录树。
  if (!cmount->is_initialized()) {
    int ret = cmount->init();
    // 初始化失败时不能继续订阅目标文件系统的映射。
    if (ret != 0)
      return ret;
  }
  // 传入旧会话标识和回收标志，Client 会拒绝空标识或与当前身份相同的标识。
  return cmount->get_client()->start_reclaim(std::string(uuid), flags,
					     cmount->get_filesystem());
}

// 结束会话回收，有待接管标识时向各 MDS 会话发送完成消息并更新身份。
extern "C" void ceph_finish_reclaim(class ceph_mount_info *cmount)
{
  cmount->get_client()->finish_reclaim();
}
// 以下 Linux 专用接口均先检查挂载，添加和移除密钥时还会传入用户标识。
// 策略读写可按描述符或节点定位，两种加密状态查询都使用挂载默认身份。
#if defined(__linux__)
extern "C" int ceph_add_fscrypt_key(struct ceph_mount_info *cmount,
                                    const char *key_data, int key_len,
				    char* out_keyid,
				    int user)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;

  return cmount->get_client()->add_fscrypt_key(key_data, key_len, out_keyid, user);
}

extern "C" int ceph_remove_fscrypt_key(struct ceph_mount_info *cmount,
                                       struct fscrypt_remove_key_arg *kid,
                                       int user)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;

  return cmount->get_client()->remove_fscrypt_key(kid, user);
}

extern "C" int ceph_get_fscrypt_key_status(struct ceph_mount_info *cmount,
                                       struct fscrypt_get_key_status_arg *arg)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;

  return cmount->get_client()->get_fscrypt_key_status(arg);
}

extern "C" int ceph_set_fscrypt_policy_v2(struct ceph_mount_info *cmount,
                                          int fd, const struct fscrypt_policy_v2 *policy)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;

  return cmount->get_client()->set_fscrypt_policy_v2(fd, *policy);
}

extern "C" int ceph_is_encrypted(struct ceph_mount_info *cmount,
                                          int fd, char* enctag)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;

  return cmount->get_client()->is_encrypted(fd, cmount->default_perms, enctag);
}

extern "C" int ceph_get_fscrypt_policy_v2(struct ceph_mount_info *cmount,
                                          int fd, struct fscrypt_policy_v2 *policy)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;

  return cmount->get_client()->get_fscrypt_policy_v2(fd, policy);
}

extern "C" int ceph_ll_set_fscrypt_policy_v2(struct ceph_mount_info *cmount,
                                          Inode *in, const struct fscrypt_policy_v2 *policy)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;

  return cmount->get_client()->ll_set_fscrypt_policy_v2(in, *policy);
}

extern "C" int ceph_ll_get_fscrypt_policy_v2(struct ceph_mount_info *cmount,
                                          Inode *in, struct fscrypt_policy_v2 *policy)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;

  return cmount->get_client()->ll_get_fscrypt_policy_v2(in, policy);
}

extern "C" int ceph_ll_is_encrypted(struct ceph_mount_info *cmount,
                                          Inode *in, char* enctag)
{
  if (!cmount->is_mounted())
    return -ENOTCONN;

  return cmount->get_client()->ll_is_encrypted(in, cmount->default_perms, enctag);
}
#endif
// This is deprecated, use ceph_ll_register_callbacks2 instead.
// 旧回调注册接口要求客户端处于挂载前状态，违反条件会触发断言。
extern "C" void ceph_ll_register_callbacks(class ceph_mount_info *cmount,
					   struct ceph_client_callback_args *args)
{
  cmount->get_client()->ll_register_callbacks(args);
}

// 新接口允许调用方通过返回码识别当前能否更换回调。
extern "C" int ceph_ll_register_callbacks2(class ceph_mount_info *cmount,
					    struct ceph_client_callback_args *args)
{
  // 在挂载中、已挂载或卸载中会返回忙，避免切换正在使用的回调。
  return cmount->get_client()->ll_register_callbacks2(args);
}


// 以挂载默认身份查询快照，将编号和元数据转换为调用方持有的 C 结果。
extern "C" int ceph_get_snap_info(struct ceph_mount_info *cmount,
                                  const char *path, struct snap_info *snap_info) {
  Client::SnapInfo info;
  // 先由 Client 按快照路径取得编号和键值映射。
  int r = cmount->get_client()->get_snap_info(path, cmount->default_perms, &info);
  // 查询失败时保留调用方原有的快照输出结构。
  if (r < 0) {
    return r;
  }

  size_t i = 0;
  // 记录总项数，另用 i 跟踪实际完成复制的项数。
  auto nr_metadata = info.metadata.size();

  // 先写入编号和条目数，调用方仍需根据最终返回码判断结果是否完整。
  snap_info->id = info.id.val;
  snap_info->nr_snap_metadata = nr_metadata;
  // 无元数据时跳过分配，代码没有改写原数组指针。
  if (nr_metadata) {
    // 清零数组使尚未填充的槽位在部分失败时也可安全释放。
    snap_info->snap_metadata = (struct snap_metadata *)calloc(nr_metadata, sizeof(struct snap_metadata));
    // 数组分配失败直接报告内存不足，此时还没有单项分配。
    if (!snap_info->snap_metadata) {
      return -ENOMEM;
    }

    // fill with key, value pairs
    // 逐对复制键值，使返回数据脱离局部映射的生命周期。
    for (auto &[key, value] : info.metadata) {
      // len(key) + '\0' + len(value) + '\0'
      // 每对键值共享一块内存，各自预留一个终止字节。
      char *kvp = (char *)malloc(key.size() + value.size() + 2);
      // 中途分配失败时保留已完成项数，退出循环统一回收。
      if (!kvp) {
        break;
      }
      // 键指向分配起点，值紧随键的终止符之后。
      char *_key = kvp;
      char *_value = kvp + key.size() + 1;

      // 分别复制原始字节并显式补齐两个字符串的终止符。
      memcpy(_key, key.c_str(), key.size());
      _key[key.size()] = '\0';
      memcpy(_value, value.c_str(), value.size());
      _value[value.size()] = '\0';

      // 两段内容都填好后再记录指针并推进完成计数。
      snap_info->snap_metadata[i].key = _key;
      snap_info->snap_metadata[i].value = _value;
      ++i;
    }
  }

  // 实际完成数不足时收回整个部分结果，避免将残缺数组交给调用方。
  if (nr_metadata && i != nr_metadata) {
    ceph_free_snap_info_buffer(snap_info);
    return -ENOMEM;
  }

  return 0;
}

// 释放快照元数据的所有分配，调用后不能再次释放原指针。
extern "C" void ceph_free_snap_info_buffer(struct snap_info *snap_info) {
  // 每项只释放位于分配起点的键，值指针指向同一块内存内部。
  for (size_t i = 0; i < snap_info->nr_snap_metadata; ++i) {
    free((void *)snap_info->snap_metadata[i].key); // malloc'd memory is key+value composite
  }
  // 最后释放数组，零项时也要求该指针为空或可释放。
  free(snap_info->snap_metadata);
}

extern "C" int ceph_get_perf_counters(struct ceph_mount_info *cmount, char **perf_dump) {
  bufferlist outbl;
  int r = cmount->get_client()->get_perf_counters(&outbl);
  if (r != 0) {
    return r;
  }

  do_out_buffer(outbl, perf_dump, NULL);
  return outbl.length();
}

// 在已挂载的文件系统中复制指定路径，按源节点类型选择目标创建方式。
extern "C" int ceph_fcopyfile(struct ceph_mount_info *cmount, const char *spath, const char *dpath, mode_t mode)
{
  // 挂载失效时无法在同一命名空间内解析两个路径。
  if (!cmount->is_mounted())
    return -ENOTCONN;
  // Client 使用默认身份检查源与目标，源为符号链接时复制链接本身。
  return cmount->get_client()->fcopyfile(spath, dpath, cmount->default_perms, mode);
}
