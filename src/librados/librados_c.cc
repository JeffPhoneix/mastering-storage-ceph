// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <limits.h>

#include "acconfig.h"
#include "common/ceph_argparse.h"
#include "common/common_init.h"
#include "common/TracepointProvider.h"
#include "common/hobject.h"
#include "common/async/waiter.h"
#include "include/rados/librados.h"

#include "librados/librados_c.h"
#include "librados/AioCompletionImpl.h"
#include "librados/IoCtxImpl.h"
#include "librados/ObjectOperationImpl.h"
#include "librados/RadosClient.h"
#include "librados/RadosXattrIter.h"
#include "librados/ListObjectImpl.h"
#include "librados/librados_util.h"

#include <string>
#include <map>
#include <set>
#include <vector>
#include <list>

#ifdef WITH_LTTNG
#define TRACEPOINT_DEFINE
#define TRACEPOINT_PROBE_DYNAMIC_LINKAGE
#include "tracing/librados.h"
#undef TRACEPOINT_PROBE_DYNAMIC_LINKAGE
#undef TRACEPOINT_DEFINE
#else
#define tracepoint(...)
#endif

#if defined(LIBRADOS_SHARED) && (defined(HAVE_ASM_SYMVER) || defined(HAVE_ATTR_SYMVER))
// prefer __attribute__() over global asm(".symver"). because the latter
// is not parsed by the compiler and is partitioned away by GCC if
// lto-partitions is enabled, in other words, these asm() statements
// are dropped by the -flto option by default. the way to address it is
// to use __attribute__. so this information can be processed by the
// C compiler, and be preserved after LTO partitions the code
#ifdef HAVE_ATTR_SYMVER
#define LIBRADOS_C_API_BASE(fn)               \
  extern __typeof (_##fn##_base) _##fn##_base __attribute__((__symver__ (#fn "@")))
#define LIBRADOS_C_API_BASE_DEFAULT(fn)       \
  extern __typeof (_##fn) _##fn __attribute__((__symver__ (#fn "@@")))
#define LIBRADOS_C_API_DEFAULT(fn, ver)       \
  extern __typeof (_##fn) _##fn __attribute__((__symver__ (#fn "@@LIBRADOS_" #ver)))
#else
#define LIBRADOS_C_API_BASE(fn)               \
  asm(".symver _" #fn "_base, " #fn "@")
#define LIBRADOS_C_API_BASE_DEFAULT(fn)       \
  asm(".symver _" #fn ", " #fn "@@")
#define LIBRADOS_C_API_DEFAULT(fn, ver)       \
  asm(".symver _" #fn ", " #fn "@@LIBRADOS_" #ver)
#endif

#define LIBRADOS_C_API_BASE_F(fn) _ ## fn ## _base
#define LIBRADOS_C_API_DEFAULT_F(fn) _ ## fn

#else
#define LIBRADOS_C_API_BASE(fn)
#define LIBRADOS_C_API_BASE_DEFAULT(fn)
#define LIBRADOS_C_API_DEFAULT(fn, ver)

#define LIBRADOS_C_API_BASE_F(fn) _ ## fn ## _base
// There shouldn't be multiple default versions of the same
// function.
#define LIBRADOS_C_API_DEFAULT_F(fn) fn
#endif

using std::ostringstream;
using std::pair;
using std::string;
using std::map;
using std::set;
using std::vector;
using std::list;

#define dout_subsys ceph_subsys_rados
#undef dout_prefix
#define dout_prefix *_dout << "librados: "

#define RADOS_LIST_MAX_ENTRIES 1024

static TracepointProvider::Traits tracepoint_traits("librados_tp.so", "rados_tracing");

/*
 * Structure of this file
 *
 * RadosClient and the related classes are the internal implementation of librados.
 * Above that layer sits the C API, found in include/rados/librados.h, and
 * the C++ API, found in include/rados/librados.hpp
 *
 * The C++ API sometimes implements things in terms of the C API.
 * Both the C++ and C API rely on RadosClient.
 *
 * Visually:
 * +--------------------------------------+
 * |             C++ API                  |
 * +--------------------+                 |
 * |       C API        |                 |
 * +--------------------+-----------------+
 * |          RadosClient                 |
 * +--------------------------------------+
 */

///////////////////////////// C API //////////////////////////////

// 为新客户端准备库模式的运行上下文，连接集群留给 rados_connect。
static CephContext *rados_create_cct(
  const char * const clustername,
  CephInitParameters *iparams)
{
  // missing things compared to global_init:
  // g_ceph_context, g_conf, g_lockdep, signal handlers
  // 按实体身份初始化配置和公共设施，返回的初始引用由创建入口释放。
  CephContext *cct = common_preinit(*iparams, CODE_ENVIRONMENT_LIBRARY, 0);
  // 空指针保留预初始化结果，传入空字符串也会显式覆盖集群名。
  if (clustername)
    cct->_conf->cluster = clustername;
  // 用当前模块的环境选项覆盖初值，再让配置观察者看到变更。
  cct->_conf.parse_env(cct->get_module_type()); // environment variables override
  // 应用合并后的配置，使客户端构造时可直接读取生效值。
  cct->_conf.apply_changes(nullptr);

  TracepointProvider::initialize<tracepoint_traits>(cct);
  return cct;
}

// 从可选的客户端短标识创建尚未连接的集群句柄。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_create)(
  rados_t *pcluster,
  const char * const id)
{
  CephInitParameters iparams(CEPH_ENTITY_TYPE_CLIENT);
  // 未指定标识时沿用初始化参数中的默认实体名。
  if (id) {
    // 调用方只传标识部分，实体类型由此入口固定为 client。
    iparams.name.set(CEPH_ENTITY_TYPE_CLIENT, id);
  }
  // 这条入口显式传空集群名，仍允许后续环境配置覆盖。
  CephContext *cct = rados_create_cct("", &iparams);

  tracepoint(librados, rados_create_enter, id);
  // C 句柄直接保存客户端地址，构造时客户端另持上下文引用。
  *pcluster = reinterpret_cast<rados_t>(new librados::RadosClient(cct));
  tracepoint(librados, rados_create_exit, 0, *pcluster);

  // 归还创建者的引用，客户端继续使用同一个上下文。
  cct->put();
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_create);

// as above, but
// 1) don't assume 'client.'; name is a full type.id namestr
// 2) allow setting clustername
// 3) flags is for future expansion (maybe some of the global_init()
//    behavior is appropriate for some consumers of librados, for instance)

// 按集群名和完整实体名创建客户端，当前实现未使用 flags。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_create2)(
  rados_t *pcluster,
  const char *const clustername,
  const char * const name,
  uint64_t flags)
{
  // client is assumed, but from_str will override
  int retval = 0;
  CephInitParameters iparams(CEPH_ENTITY_TYPE_CLIENT);
  // 缺少名字或无法解析实体类型和标识时记下参数错误。
  if (!name || !iparams.name.from_str(name)) {
    retval = -EINVAL;
  }

  // 即使名字无效也会创建临时上下文，下面两条路径共用释放点。
  CephContext *cct = rados_create_cct(clustername, &iparams);
  tracepoint(librados, rados_create2_enter, clustername, name, flags);
  // 只有解析成功才写出新句柄，失败时调用方不能使用输出值。
  if (retval == 0) {
    // 客户端另持上下文引用，后续仍需调用 rados_connect 建立连接。
    *pcluster = reinterpret_cast<rados_t>(new librados::RadosClient(cct));
  }
  tracepoint(librados, rados_create2_exit, retval, *pcluster);

  // 失败时没有客户端接手引用，也要归还预初始化所得引用。
  cct->put();
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_create2);

/* This function is intended for use by Ceph daemons. These daemons have
 * already called global_init and want to use that particular configuration for
 * their cluster.
 */
// 为已有运行上下文单独创建客户端，沿用守护进程的配置。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_create_with_context)(
  rados_t *pcluster,
  rados_config_t cct_)
{
  CephContext *cct = (CephContext *)cct_;
  TracepointProvider::initialize<tracepoint_traits>(cct);

  tracepoint(librados, rados_create_with_context_enter, cct_);
  // 构造函数自行持有上下文，调用方原有的引用仍归调用方。
  librados::RadosClient *radosp = new librados::RadosClient(cct);
  *pcluster = (void *)radosp;
  tracepoint(librados, rados_create_with_context_exit, 0, *pcluster);
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_create_with_context);

// 借出客户端使用的配置上下文，此处不增加引用。
extern "C" rados_config_t LIBRADOS_C_API_DEFAULT_F(rados_cct)(rados_t cluster)
{
  tracepoint(librados, rados_cct_enter, cluster);
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  rados_config_t retval = (rados_config_t)client->cct;
  tracepoint(librados, rados_cct_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_cct);

// 在已创建的句柄上启动连接并透传连接结果。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_connect)(rados_t cluster)
{
  tracepoint(librados, rados_connect_enter, cluster);
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  // 由客户端初始化通信和认证，创建句柄成功不能替代这一步。
  int retval = client->connect();
  tracepoint(librados, rados_connect_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_connect);

// 关闭客户端并销毁 C 句柄指向的实例。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_shutdown)(rados_t cluster)
{
  tracepoint(librados, rados_shutdown_enter, cluster);
  librados::RadosClient *radosp = (librados::RadosClient *)cluster;
  // 先停止客户端通信，再释放实例，调用方随后不能复用原地址。
  radosp->shutdown();
  // 销毁客户端会归还它持有的上下文引用，关闭前需要另行等待在途写。
  delete radosp;
  tracepoint(librados, rados_shutdown_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_shutdown);

// 查询当前客户端会话的实例编号，区别于创建时的实体名。
extern "C" uint64_t LIBRADOS_C_API_DEFAULT_F(rados_get_instance_id)(
  rados_t cluster)
{
  tracepoint(librados, rados_get_instance_id_enter, cluster);
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  uint64_t retval = client->get_instance_id();
  tracepoint(librados, rados_get_instance_id_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_get_instance_id);

// 读取集群要求的最低 OSD 发布版本。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_get_min_compatible_osd)(
  rados_t cluster,
  int8_t* require_osd_release)
{
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  return client->get_min_compatible_osd(require_osd_release);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_get_min_compatible_osd);

// 分别返回兼容客户端版本和集群显式要求的客户端版本。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_get_min_compatible_client)(
  rados_t cluster,
  int8_t* min_compat_client,
  int8_t* require_min_compat_client)
{
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  return client->get_min_compatible_client(min_compat_client,
                                           require_min_compat_client);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_get_min_compatible_client);

// 查询本库的编译版本，三个分量均允许独立省略。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_version)(
  int *major, int *minor, int *extra)
{
  tracepoint(librados, rados_version_enter, major, minor, extra);
  if (major)
    *major = LIBRADOS_VER_MAJOR;
  if (minor)
    *minor = LIBRADOS_VER_MINOR;
  if (extra)
    *extra = LIBRADOS_VER_EXTRA;
  tracepoint(librados, rados_version_exit, LIBRADOS_VER_MAJOR, LIBRADOS_VER_MINOR, LIBRADOS_VER_EXTRA);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_version);


// -- config --
// 为句柄加载配置文件，并在成功后重新应用环境覆盖项。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_conf_read_file)(
  rados_t cluster,
  const char *path_list)
{
  tracepoint(librados, rados_conf_read_file_enter, cluster, path_list);
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  auto& conf = client->cct->_conf;
  ostringstream warnings;
  // 收集解析警告，便于失败时连同配置错误一起报告。
  int ret = conf.parse_config_files(path_list, &warnings, 0);
  // 解析失败直接返回原错误，跳过后续环境解析和变更通知。
  if (ret) {
    if (warnings.tellp() > 0)
      lderr(client->cct) << warnings.str() << dendl;
    client->cct->_conf.complain_about_parse_error(client->cct);
    tracepoint(librados, rados_conf_read_file_exit, ret);
    return ret;
  }
  // 文件选项先读入，环境中的同名选项后生效。
  conf.parse_env(client->cct->get_module_type()); // environment variables override

  // 发布变更后仍检查解析过程中积累的问题。
  conf.apply_changes(nullptr);
  client->cct->_conf.complain_about_parse_error(client->cct);
  tracepoint(librados, rados_conf_read_file_exit, 0);
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_conf_read_file);

// 从参数向量中消费库选项，此入口不返回剩余参数。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_conf_parse_argv)(
  rados_t cluster,
  int argc,
  const char **argv)
{
  tracepoint(librados, rados_conf_parse_argv_enter, cluster, argc);
  int i;
  for(i = 0; i < argc; i++) {
    tracepoint(librados, rados_conf_parse_argv_arg, argv[i]);
  }
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  auto& conf = client->cct->_conf;
  // 转成可删减的参数容器，避免改写调用方传入的指针数组。
  auto args = argv_to_vec(argc, argv);
  int ret = conf.parse_argv(args);
  // 解析出错时跳过配置发布并返回解析器的错误码。
  if (ret) {
    tracepoint(librados, rados_conf_parse_argv_exit, ret);
    return ret;
  }
  // 解析成功后通知依赖这些选项的组件。
  conf.apply_changes(nullptr);
  tracepoint(librados, rados_conf_parse_argv_exit, 0);
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_conf_parse_argv);

// like above, but return the remainder of argv to contain remaining
// unparsed args.  Must be allocated to at least argc by caller.
// remargv will contain n <= argc pointers to original argv[], the end
// of which may be NULL

// 解析库选项并把未消费的参数指针交还上层应用。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_conf_parse_argv_remainder)(
  rados_t cluster, int argc,
  const char **argv,
  const char **remargv)
{
  tracepoint(librados, rados_conf_parse_argv_remainder_enter, cluster, argc);
  unsigned int i;
  for(i = 0; i < (unsigned int) argc; i++) {
    tracepoint(librados, rados_conf_parse_argv_remainder_arg, argv[i]);
  }
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  auto& conf = client->cct->_conf;
  vector<const char*> args;
  // 逐项借用原字符串，剩余参数仍依赖原字符串的生命周期。
  for (int i=0; i<argc; i++)
    args.push_back(argv[i]);
  // 解析器从副本中移除识别的选项。
  int ret = conf.parse_argv(args);
  // 出错时不填充剩余参数数组。
  if (ret) {
    tracepoint(librados, rados_conf_parse_argv_remainder_exit, ret);
    return ret;
  }
  // 先应用配置，再检查剩余参数数量没有超过输入槽位数。
  conf.apply_changes(NULL);
  ceph_assert(args.size() <= (unsigned int)argc);
  // 保持未消费参数的顺序，多出的输出槽位全部填空指针。
  for (i = 0; i < (unsigned int)argc; ++i) {
    if (i < args.size())
      remargv[i] = args[i];
    else
      remargv[i] = (const char *)NULL;
    tracepoint(librados, rados_conf_parse_argv_remainder_remarg, remargv[i]);
  }
  tracepoint(librados, rados_conf_parse_argv_remainder_exit, 0);
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_conf_parse_argv_remainder);

// 按当前模块类型从指定环境变量读取并应用配置。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_conf_parse_env)(
  rados_t cluster, const char *env)
{
  tracepoint(librados, rados_conf_parse_env_enter, cluster, env);
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  auto& conf = client->cct->_conf;
  conf.parse_env(client->cct->get_module_type(), env);
  conf.apply_changes(nullptr);
  tracepoint(librados, rados_conf_parse_env_exit, 0);
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_conf_parse_env);

// 修改单项配置，只有设置成功才通知配置观察者。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_conf_set)(
  rados_t cluster,
  const char *option,
  const char *value)
{
  tracepoint(librados, rados_conf_set_enter, cluster, option, value);
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  auto& conf = client->cct->_conf;
  // 让配置层校验选项和值，失败时原样返回错误码。
  int ret = conf.set_val(option, value);
  if (ret) {
    tracepoint(librados, rados_conf_set_exit, ret);
    return ret;
  }
  conf.apply_changes(nullptr);
  tracepoint(librados, rados_conf_set_exit, 0);
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_conf_set);

/* cluster info */
// 将集群容量和对象计数转换为 C 统计结构。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_cluster_stat)(
  rados_t cluster,
  rados_cluster_stat_t *result)
{
  tracepoint(librados, rados_cluster_stat_enter, cluster);
  librados::RadosClient *client = (librados::RadosClient *)cluster;

  ceph_statfs stats;
  // 获取统计后会无条件复制字段，调用方应先检查返回码。
  int r = client->get_fs_stats(stats);
  // 三个容量字段沿用统计接口的 KiB 单位。
  result->kb = stats.kb;
  result->kb_used = stats.kb_used;
  result->kb_avail = stats.kb_avail;
  result->num_objects = stats.num_objects;
  tracepoint(librados, rados_cluster_stat_exit, r, result->kb, result->kb_used, result->kb_avail, result->num_objects);
  return r;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_cluster_stat);

// 按调用方提供的字节容量读取选项的文本值。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_conf_get)(
  rados_t cluster,
  const char *option,
  char *buf, size_t len)
{
  tracepoint(librados, rados_conf_get_enter, cluster, option, len);
  char *tmp = buf;
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  const auto& conf = client->cct->_conf;
  // 配置层接收指针地址，这里只向外返回读取状态。
  int retval = conf.get_val(option, &tmp, len);
  tracepoint(librados, rados_conf_get_exit, retval, retval ? "" : option);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_conf_get);

// 把池名解析为池编号，负值表示查询失败。
extern "C" int64_t LIBRADOS_C_API_DEFAULT_F(rados_pool_lookup)(
  rados_t cluster,
  const char *name)
{
  tracepoint(librados, rados_pool_lookup_enter, cluster, name);
  librados::RadosClient *radosp = (librados::RadosClient *)cluster;
  // 客户端在池名未命中时会尝试追上最新映射后再查。
  int64_t retval = radosp->lookup_pool(name);
  tracepoint(librados, rados_pool_lookup_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_pool_lookup);

// 根据池编号查询名称，成功返回不含终止符的字节数。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_pool_reverse_lookup)(
  rados_t cluster,
  int64_t id,
  char *buf,
  size_t maxlen)
{
  tracepoint(librados, rados_pool_reverse_lookup_enter, cluster, id, maxlen);
  librados::RadosClient *radosp = (librados::RadosClient *)cluster;
  std::string name;
  // 先取完整池名，查找失败时不触碰输出缓冲区。
  int r = radosp->pool_get_name(id, &name, true);
  if (r < 0) {
    tracepoint(librados, rados_pool_reverse_lookup_exit, r, "");
    return r;
  }
  // 即使名称本身刚好放得下，也还需要一个字节写终止符。
  if (name.length() >= maxlen) {
    tracepoint(librados, rados_pool_reverse_lookup_exit, -ERANGE, "");
    return -ERANGE;
  }
  strcpy(buf, name.c_str());
  int retval = name.length();
  tracepoint(librados, rados_pool_reverse_lookup_exit, retval, buf);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_pool_reverse_lookup);

// 取出集群唯一标识的文本表示。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_cluster_fsid)(
  rados_t cluster,
  char *buf,
  size_t maxlen)
{
  tracepoint(librados, rados_cluster_fsid_enter, cluster, maxlen);
  librados::RadosClient *radosp = (librados::RadosClient *)cluster;
  std::string fsid;
  // 从客户端读取完整标识后再检查输出容量。
  radosp->get_fsid(&fsid);
  // 空间不足时返回范围错误，避免交付截断的标识。
  if (fsid.length() >= maxlen) {
    tracepoint(librados, rados_cluster_fsid_exit, -ERANGE, "");
    return -ERANGE;
  }
  strcpy(buf, fsid.c_str());
  int retval = fsid.length();
  tracepoint(librados, rados_cluster_fsid_exit, retval, buf);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_cluster_fsid);

// 等待客户端追上查询到的最新 OSDMap 版本。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_wait_for_latest_osdmap)(
  rados_t cluster)
{
  tracepoint(librados, rados_wait_for_latest_osdmap_enter, cluster);
  librados::RadosClient *radosp = (librados::RadosClient *)cluster;
  int retval = radosp->wait_for_latest_osdmap();
  tracepoint(librados, rados_wait_for_latest_osdmap_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_wait_for_latest_osdmap);

// 按客户端地址申请加入阻止列表，过期参数以秒为单位。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_blocklist_add)(
  rados_t cluster,
  char *client_address,
  uint32_t expire_seconds)
{
  librados::RadosClient *radosp = (librados::RadosClient *)cluster;
  return radosp->blocklist_add(client_address, expire_seconds);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_blocklist_add);

// 旧接口沿用新接口的地址和过期语义。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_blacklist_add)(
  rados_t cluster,
  char *client_address,
  uint32_t expire_seconds)
{
  return LIBRADOS_C_API_DEFAULT_F(rados_blocklist_add)(
    cluster, client_address, expire_seconds);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_blacklist_add);

// 复制客户端地址文本，返回的副本由调用方释放。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_getaddrs)(
  rados_t cluster,
  char** addrs)
{
  librados::RadosClient *radosp = (librados::RadosClient *)cluster;
  auto s = radosp->get_addrs();
  // 脱离局部字符串的存储，分配结果直接通过指针交付。
  *addrs = strdup(s.c_str());
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_getaddrs);

// 让此上下文后续请求携带满状态下仍尝试提交的标志。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_set_osdmap_full_try)(
  rados_ioctx_t io)
{
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  ctx->extra_op_flags |= CEPH_OSD_FLAG_FULL_TRY;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_set_osdmap_full_try);

// 只清除满状态尝试位，保留其他操作标志。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_unset_osdmap_full_try)(
  rados_ioctx_t io)
{
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  ctx->extra_op_flags &= ~CEPH_OSD_FLAG_FULL_TRY;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_unset_osdmap_full_try);

// 池级入口和映射级入口设置的是同一个标志位。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_set_pool_full_try)(
  rados_ioctx_t io)
{
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  ctx->extra_op_flags |= CEPH_OSD_FLAG_FULL_TRY;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_set_pool_full_try);

// 该位没有按入口计数，从任一入口清除都会影响后续请求。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_unset_pool_full_try)(
  rados_ioctx_t io)
{
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  ctx->extra_op_flags &= ~CEPH_OSD_FLAG_FULL_TRY;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_unset_pool_full_try);

// 在当前池启用应用标识，非零 force 表示请求强制启用。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_application_enable)(
  rados_ioctx_t io,
  const char *app_name,
  int force)
{
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  return ctx->application_enable(app_name, force != 0);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_application_enable);

// 将池上启用的应用名按集合顺序打包为连续的 C 字符串。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_application_list)(
  rados_ioctx_t io,
  char *values,
  size_t *values_len)
{
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  std::set<std::string> app_names;
  // 查询失败时直接返回，尚未写入名称或长度。
  int r = ctx->application_list(&app_names);
  if (r < 0) {
    return r;
  }

  size_t total_len = 0;
  // 先累计每个名称连同自身终止符所占的字节数。
  for (auto app_name : app_names) {
    total_len += app_name.size() + 1;
  }

  // 容量不足时仅回填所需长度，调用方可扩大缓冲区重试。
  if (*values_len < total_len) {
    *values_len = total_len;
    return -ERANGE;
  }

  char *values_p = values;
  // 按完整字符串移动写指针，下一项紧跟上一项的终止符。
  for (auto app_name : app_names) {
    size_t len = app_name.size() + 1;
    strncpy(values_p, app_name.c_str(), len);
    values_p += len;
  }
  // 这里还写一个列表终止字节，前面的 total_len 未计入它。
  *values_p = '\0';
  *values_len = total_len;
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_application_list);

// 读取指定应用的单个元数据值，长度包含字符串终止符。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_application_metadata_get)(
  rados_ioctx_t io,
  const char *app_name,
  const char *key,
  char *value,
  size_t *value_len)
{
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  std::string value_str;
  // 先区分元数据查询失败和调用方缓冲区不足。
  int r = ctx->application_metadata_get(app_name, key, &value_str);
  if (r < 0) {
    return r;
  }

  size_t len = value_str.size() + 1;
  // 空间不够时回报完整长度，不复制部分值。
  if (*value_len < len) {
    *value_len = len;
    return -ERANGE;
  }

  // 成功时连同终止符一起复制并更新实际长度。
  strncpy(value, value_str.c_str(), len);
  *value_len = len;
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_application_metadata_get);

// 在当前池的应用名下设置指定键值。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_application_metadata_set)(
  rados_ioctx_t io,
  const char *app_name,
  const char *key,
  const char *value)
{
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  return ctx->application_metadata_set(app_name, key, value);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_application_metadata_set);

// 删除指定应用的一项元数据，保留应用本身。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_application_metadata_remove)(
  rados_ioctx_t io,
  const char *app_name,
  const char *key)
{
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  return ctx->application_metadata_remove(app_name, key);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_application_metadata_remove);

// 用两个并行的字符串列表交付应用元数据，按位置配对。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_application_metadata_list)(
  rados_ioctx_t io,
  const char *app_name,
  char *keys, size_t *keys_len,
  char *values, size_t *vals_len)
{
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  std::map<std::string, std::string> metadata;
  // 查询失败直接返回，两个列表都还未写入。
  int r = ctx->application_metadata_list(app_name, &metadata);
  if (r < 0) {
    return r;
  }

  size_t total_key_len = 0;
  size_t total_val_len = 0;
  // 分别累计键和值的字节数，每项都计入自己的终止符。
  for (auto pair : metadata) {
    total_key_len += pair.first.size() + 1;
    total_val_len += pair.second.size() + 1;
  }

  // 任一侧不足就同时回填两侧需求，避免输出无法配对的半份数据。
  if (*keys_len < total_key_len || *vals_len < total_val_len) {
    *keys_len = total_key_len;
    *vals_len = total_val_len;
    return -ERANGE;
  }

  char *keys_p = keys;
  char *vals_p = values;
  // 按同一轮遍历顺序写入键和值，两侧游标按各自长度前进。
  for (auto pair : metadata) {
    size_t key_len = pair.first.size() + 1;
    strncpy(keys_p, pair.first.c_str(), key_len);
    keys_p += key_len;

    size_t val_len = pair.second.size() + 1;
    strncpy(vals_p, pair.second.c_str(), val_len);
    vals_p += val_len;
  }
  // 两个列表各追加一个额外零字节，返回长度均未包括这个字节。
  *keys_p = '\0';
  *keys_len = total_key_len;

  *vals_p = '\0';
  *vals_len = total_val_len;
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_application_metadata_list);

// 列出池名并返回容纳整个列表所需的字节数。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_pool_list)(
  rados_t cluster,
  char *buf,
  size_t len)
{
  tracepoint(librados, rados_pool_list_enter, cluster, len);
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  std::list<std::pair<int64_t, std::string> > pools;
  // 先取得池编号和名称，查询出错时不生成列表。
  int r = client->pool_list(pools);
  if (r < 0) {
    tracepoint(librados, rados_pool_list_exit, r);
    return r;
  }

  // 零容量可用于询问长度，声明了可写空间就必须给出地址。
  if (len > 0 && !buf) {
    tracepoint(librados, rados_pool_list_exit, -EINVAL);
    return -EINVAL;
  }

  char *b = buf;
  // 预先清零，使每个待写位置都从空字符串开始。
  if (b) {
    // FIPS zeroization audit 20191116: this memset is not security related.
    memset(b, 0, len);
  }
  int needed = 0;
  std::list<std::pair<int64_t, std::string> >::const_iterator i = pools.begin();
  std::list<std::pair<int64_t, std::string> >::const_iterator p_end =
    pools.end();
  // 从首项开始复制连续的完整池名。
  for (; i != p_end; ++i) {
    int rl = i->second.length() + 1;
    // 当前项放不下就停止复制，保留迭代器供后续计数。
    if (len < (unsigned)rl)
      break;
    const char* pool = i->second.c_str();
    tracepoint(librados, rados_pool_list_pool, pool);
    if (b) {
      strncat(b, pool, rl);
      b += rl;
    }
    // 将本项终止符计入已用空间，再扣减剩余容量。
    needed += rl;
    len -= rl;
  }
  // 未复制的名称也要计入需求，零容量查询从这里统计全部项。
  for (; i != p_end; ++i) {
    int rl = i->second.length() + 1;
    needed += rl;
  }
  // 为列表末尾的空字符串再预留一个字节。
  int retval = needed + 1;
  tracepoint(librados, rados_pool_list_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_pool_list);

extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_inconsistent_pg_list)(
  rados_t cluster,
  int64_t pool_id,
  char *buf,
  size_t len)
{
  tracepoint(librados, rados_inconsistent_pg_list_enter, cluster, pool_id, len);
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  std::vector<std::string> pgs;
  if (int r = client->get_inconsistent_pgs(pool_id, &pgs); r < 0) {
    tracepoint(librados, rados_inconsistent_pg_list_exit, r);
    return r;
  }

  if (len > 0 && !buf) {
    tracepoint(librados, rados_inconsistent_pg_list_exit, -EINVAL);
    return -EINVAL;
  }

  char *b = buf;
  if (b) {
    // FIPS zeroization audit 20191116: this memset is not security related.
    memset(b, 0, len);
  }
  int needed = 0;
  for (const auto& s : pgs) {
    unsigned rl = s.length() + 1;
    if (b && len >= rl) {
      tracepoint(librados, rados_inconsistent_pg_list_pg, s.c_str());
      strncat(b, s.c_str(), rl);
      b += rl;
      len -= rl;
    }
    needed += rl;
  }
  int retval = needed + 1;
  tracepoint(librados, rados_inconsistent_pg_list_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_inconsistent_pg_list);


// 将以空键结束的交替键值字符串转换为映射。
static void dict_to_map(const char *dict,
                        std::map<std::string, std::string>* dict_map)
{
  // 输入没有独立长度，每轮必须能读到完整的键和值及其终止符。
  while (*dict != '\0') {
    const char* key = dict;
    dict += strlen(key) + 1;
    const char* value = dict;
    dict += strlen(value) + 1;
    // 重复键以最后一次读到的值为准。
    (*dict_map)[key] = value;
  }
}

// 将服务名、守护进程名和元数据一起注册到客户端。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_service_register)(
  rados_t cluster,
  const char *service,
  const char *daemon,
  const char *metadata_dict)
{
  librados::RadosClient *client = (librados::RadosClient *)cluster;

  std::map<std::string, std::string> metadata;
  // 先复制字典内容，注册接口无需保存原始字符串序列。
  dict_to_map(metadata_dict, &metadata);

  return client->service_daemon_register(service, daemon, metadata);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_service_register);

// 为已注册的服务实例提交状态字典。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_service_update_status)(
  rados_t cluster,
  const char *status_dict)
{
  librados::RadosClient *client = (librados::RadosClient *)cluster;

  std::map<std::string, std::string> status;
  // 按注册时的字典格式解包，再把映射移交客户端。
  dict_to_map(status_dict, &status);

  return client->service_daemon_update_status(std::move(status));
}
LIBRADOS_C_API_BASE_DEFAULT(rados_service_update_status);

// 把分段二进制结果复制成可由 rados_buffer_free 释放的连续内存。
static void do_out_buffer(bufferlist& outbl, char **outbuf, size_t *outbuflen)
{
  // 输出指针可省略，只查询长度时无需分配副本。
  if (outbuf) {
    // 非空结果按实际字节数分配，空结果用空指针表示。
    if (outbl.length() > 0) {
      *outbuf = (char *)malloc(outbl.length());
      memcpy(*outbuf, outbl.c_str(), outbl.length());
    } else {
      *outbuf = NULL;
    }
  }
  // 长度独立于数据指针返回，不额外计算字符串终止符。
  if (outbuflen)
    *outbuflen = outbl.length();
}

// 按字节复制文本结果，调用方须结合长度读取。
static void do_out_buffer(string& outbl, char **outbuf, size_t *outbuflen)
{
  // 仅在请求内容时分配副本，空串对应空指针。
  if (outbuf) {
    if (outbl.length() > 0) {
      *outbuf = (char *)malloc(outbl.length());
      memcpy(*outbuf, outbl.c_str(), outbl.length());
    } else {
      *outbuf = NULL;
    }
  }
  // 即使未索取内容也可以取得文本的字节数。
  if (outbuflen)
    *outbuflen = outbl.length();
}

extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_ping_monitor)(
  rados_t cluster,
  const char *mon_id,
  char **outstr,
  size_t *outstrlen)
{
  tracepoint(librados, rados_ping_monitor_enter, cluster, mon_id);
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  string str;

  if (!mon_id) {
    tracepoint(librados, rados_ping_monitor_exit, -EINVAL, NULL, NULL);
    return -EINVAL;
  }

  int ret = client->ping_monitor(mon_id, &str);
  if (ret == 0) {
    do_out_buffer(str, outstr, outstrlen);
  }
  tracepoint(librados, rados_ping_monitor_exit, ret, ret < 0 ? NULL : outstr, ret < 0 ? NULL : outstrlen);
  return ret;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ping_monitor);

// 将命令参数和二进制输入交给监视器，分别交付数据与状态文本。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_mon_command)(
  rados_t cluster,
  const char **cmd, size_t cmdlen,
  const char *inbuf, size_t inbuflen,
  char **outbuf, size_t *outbuflen,
  char **outs, size_t *outslen)
{
  tracepoint(librados, rados_mon_command_enter, cluster, cmdlen, inbuf, inbuflen);
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  bufferlist inbl;
  bufferlist outbl;
  string outstring;
  vector<string> cmdvec;

  // cmdlen 统计字符串个数，按原顺序复制命令片段。
  for (size_t i = 0; i < cmdlen; i++) {
    tracepoint(librados, rados_mon_command_cmd, cmd[i]);
    cmdvec.push_back(cmd[i]);
  }

  // 输入按字节长度复制，允许中间包含零字节。
  inbl.append(inbuf, inbuflen);
  // 将命令和输入移交客户端，两个输出容器留在本层接收答复。
  int ret = client->mon_command(std::move(cmdvec), std::move(inbl), &outbl, &outstring);

  // 即使命令失败也提取已有输出，调用方可据此查看错误说明。
  do_out_buffer(outbl, outbuf, outbuflen);
  do_out_buffer(outstring, outs, outslen);
  tracepoint(librados, rados_mon_command_exit, ret, outbuf, outbuflen, outs, outslen);
  return ret;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_mon_command);

// 允许以监视器序号或名称指定命令目标。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_mon_command_target)(
  rados_t cluster,
  const char *name,
  const char **cmd, size_t cmdlen,
  const char *inbuf, size_t inbuflen,
  char **outbuf, size_t *outbuflen,
  char **outs, size_t *outslen)
{
  tracepoint(librados, rados_mon_command_target_enter, cluster, name, cmdlen, inbuf, inbuflen);
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  bufferlist inbl;
  bufferlist outbl;
  string outstring;
  vector<string> cmdvec;

  // is this a numeric id?
  char *endptr;
  // 清除旧错误，以便区分本次十进制转换的溢出。
  errno = 0;
  long rank = strtol(name, &endptr, 10);
  // 溢出、未读到数字或仍有尾部字符时退回名称寻址。
  if ((errno == ERANGE && (rank == LONG_MAX || rank == LONG_MIN)) ||
      (errno != 0 && rank == 0) ||
      endptr == name ||    // no digits
      *endptr != '\0') {   // extra characters
    rank = -1;
  }

  // 复制全部命令片段，目标选择不改变参数顺序。
  for (size_t i = 0; i < cmdlen; i++) {
    tracepoint(librados, rados_mon_command_target_cmd, cmd[i]);
    cmdvec.push_back(cmd[i]);
  }

  inbl.append(inbuf, inbuflen);
  int ret;
  // 仅非负序号走数值重载，其余情况保留原始名字。
  if (rank >= 0)
    ret = client->mon_command(rank, std::move(cmdvec), std::move(inbl), &outbl, &outstring);
  else
    ret = client->mon_command(name, std::move(cmdvec), std::move(inbl), &outbl, &outstring);

  // 两种寻址方式共用相同的二进制和文本输出约定。
  do_out_buffer(outbl, outbuf, outbuflen);
  do_out_buffer(outstring, outs, outslen);
  tracepoint(librados, rados_mon_command_target_exit, ret, outbuf, outbuflen, outs, outslen);
  return ret;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_mon_command_target);

// 向指定编号的 OSD 发送命令。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_osd_command)(
  rados_t cluster, int osdid, const char **cmd,
  size_t cmdlen,
  const char *inbuf, size_t inbuflen,
  char **outbuf, size_t *outbuflen,
  char **outs, size_t *outslen)
{
  tracepoint(librados, rados_osd_command_enter, cluster, osdid, cmdlen, inbuf, inbuflen);
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  bufferlist inbl;
  bufferlist outbl;
  string outstring;
  vector<string> cmdvec;

  // 顺序收集命令字符串，再单独封装定长输入数据。
  for (size_t i = 0; i < cmdlen; i++) {
    tracepoint(librados, rados_osd_command_cmd, cmd[i]);
    cmdvec.push_back(cmd[i]);
  }

  inbl.append(inbuf, inbuflen);
  // 按 osdid 定位目标，保留远端返回码。
  int ret = client->osd_command(osdid, std::move(cmdvec), std::move(inbl), &outbl, &outstring);

  // 独立复制结果和状态说明，避免引用局部容器。
  do_out_buffer(outbl, outbuf, outbuflen);
  do_out_buffer(outstring, outs, outslen);
  tracepoint(librados, rados_osd_command_exit, ret, outbuf, outbuflen, outs, outslen);
  return ret;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_osd_command);

// 由客户端选择管理器接收命令。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_mgr_command)(
  rados_t cluster, const char **cmd,
  size_t cmdlen,
  const char *inbuf, size_t inbuflen,
  char **outbuf, size_t *outbuflen,
  char **outs, size_t *outslen)
{
  tracepoint(librados, rados_mgr_command_enter, cluster, cmdlen, inbuf,
      inbuflen);

  librados::RadosClient *client = (librados::RadosClient *)cluster;
  bufferlist inbl;
  bufferlist outbl;
  string outstring;
  vector<string> cmdvec;

  // 将命令数组转换为可移交给管理器客户端的字符串向量。
  for (size_t i = 0; i < cmdlen; i++) {
    tracepoint(librados, rados_mgr_command_cmd, cmd[i]);
    cmdvec.push_back(cmd[i]);
  }

  // 二进制负载与命令片段分开传递。
  inbl.append(inbuf, inbuflen);
  int ret = client->mgr_command(std::move(cmdvec), std::move(inbl), &outbl, &outstring);

  // 分别导出管理器返回的数据和文本，长度均按字节计算。
  do_out_buffer(outbl, outbuf, outbuflen);
  do_out_buffer(outstring, outs, outslen);
  tracepoint(librados, rados_mgr_command_exit, ret, outbuf, outbuflen, outs,
      outslen);
  return ret;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_mgr_command);

// 按名称指定接收命令的管理器。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_mgr_command_target)(
  rados_t cluster,
  const char *name,
  const char **cmd,
  size_t cmdlen,
  const char *inbuf, size_t inbuflen,
  char **outbuf, size_t *outbuflen,
  char **outs, size_t *outslen)
{
  tracepoint(librados, rados_mgr_command_target_enter, cluster, name, cmdlen,
	     inbuf, inbuflen);

  librados::RadosClient *client = (librados::RadosClient *)cluster;
  bufferlist inbl;
  bufferlist outbl;
  string outstring;
  vector<string> cmdvec;

  // 保留命令片段边界，目标名通过独立参数传递。
  for (size_t i = 0; i < cmdlen; i++) {
    tracepoint(librados, rados_mgr_command_target_cmd, cmd[i]);
    cmdvec.push_back(cmd[i]);
  }

  inbl.append(inbuf, inbuflen);
  // 选择带名称的重载并交出输入缓冲区。
  int ret = client->mgr_command(name, std::move(cmdvec), std::move(inbl), &outbl, &outstring);

  // 无论返回码如何都保留管理器提供的输出。
  do_out_buffer(outbl, outbuf, outbuflen);
  do_out_buffer(outstring, outs, outslen);
  tracepoint(librados, rados_mgr_command_target_exit, ret, outbuf, outbuflen,
	     outs, outslen);
  return ret;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_mgr_command_target);

// 将命令路由到文本标识指定的归置组。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_pg_command)(
  rados_t cluster, const char *pgstr,
  const char **cmd, size_t cmdlen,
  const char *inbuf, size_t inbuflen,
  char **outbuf, size_t *outbuflen,
  char **outs, size_t *outslen)
{
  tracepoint(librados, rados_pg_command_enter, cluster, pgstr, cmdlen, inbuf, inbuflen);
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  bufferlist inbl;
  bufferlist outbl;
  string outstring;
  pg_t pgid;
  vector<string> cmdvec;

  // 逐项收集命令参数，输入正文另按字节复制。
  for (size_t i = 0; i < cmdlen; i++) {
    tracepoint(librados, rados_pg_command_cmd, cmd[i]);
    cmdvec.push_back(cmd[i]);
  }

  inbl.append(inbuf, inbuflen);
  // 无法解析归置组时在本地返回参数错误，不发请求。
  if (!pgid.parse(pgstr))
    return -EINVAL;

  // 使用解析出的归置组标识提交命令。
  int ret = client->pg_command(pgid, std::move(cmdvec), std::move(inbl), &outbl, &outstring);

  // 将两个局部结果复制到调用方可独立释放的内存中。
  do_out_buffer(outbl, outbuf, outbuflen);
  do_out_buffer(outstring, outs, outslen);
  tracepoint(librados, rados_pg_command_exit, ret, outbuf, outbuflen, outs, outslen);
  return ret;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_pg_command);

// 归还库通过 malloc 分配的输出副本，空指针无需操作。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_buffer_free)(char *buf)
{
  tracepoint(librados, rados_buffer_free_enter, buf);
  if (buf)
    free(buf);
  tracepoint(librados, rados_buffer_free_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_buffer_free);

extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_monitor_log)(
  rados_t cluster,
  const char *level,
  rados_log_callback_t cb,
  void *arg)
{
  tracepoint(librados, rados_monitor_log_enter, cluster, level, cb, arg);
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  int retval = client->monitor_log(level, cb, nullptr, arg);
  tracepoint(librados, rados_monitor_log_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_monitor_log);

extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_monitor_log2)(
  rados_t cluster,
  const char *level,
	rados_log_callback2_t cb,
  void *arg)
{
  tracepoint(librados, rados_monitor_log2_enter, cluster, level, cb, arg);
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  int retval = client->monitor_log(level, nullptr, cb, arg);
  tracepoint(librados, rados_monitor_log2_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_monitor_log2);

// 按池名建立对象操作上下文，后续读写通过它定位池。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_ioctx_create)(
  rados_t cluster,
  const char *name,
  rados_ioctx_t *io)
{
  tracepoint(librados, rados_ioctx_create_enter, cluster, name);
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  librados::IoCtxImpl *ctx;

  // 由客户端解析池并创建实现对象，失败时不写出句柄。
  int r = client->create_ioctx(name, &ctx);
  if (r < 0) {
    tracepoint(librados, rados_ioctx_create_exit, r, NULL);
    return r;
  }

  // 交付实现地址并为 C 句柄持有一份引用。
  *io = ctx;
  ctx->get();
  tracepoint(librados, rados_ioctx_create_exit, 0, ctx);
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_create);

// 按池编号建立与当前客户端关联的操作上下文。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_ioctx_create2)(
  rados_t cluster,
  int64_t pool_id,
  rados_ioctx_t *io)
{
  tracepoint(librados, rados_ioctx_create2_enter, cluster, pool_id);
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  librados::IoCtxImpl *ctx;

  // 编号交给客户端校验，失败时不能对局部指针取引用。
  int r = client->create_ioctx(pool_id, &ctx);
  if (r < 0) {
    tracepoint(librados, rados_ioctx_create2_exit, r, NULL);
    return r;
  }

  // 与按名称创建相同，句柄引用由 rados_ioctx_destroy 归还。
  *io = ctx;
  ctx->get();
  tracepoint(librados, rados_ioctx_create2_exit, 0, ctx);
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_create2);

// 放弃调用方持有的上下文引用，空句柄可直接跳过。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_ioctx_destroy)(rados_ioctx_t io)
{
  tracepoint(librados, rados_ioctx_destroy_enter, io);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  if (ctx) {
    // 已登记的异步写另持引用，归还句柄本身不等待写完成。
    ctx->put();
  }
  tracepoint(librados, rados_ioctx_destroy_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_destroy);

// 查询当前池的用量、对象状态和累计读写统计。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_ioctx_pool_stat)(
  rados_ioctx_t io,
  struct rados_pool_stat_t *stats)
{
  tracepoint(librados, rados_ioctx_pool_stat_enter, io);
  librados::IoCtxImpl *io_ctx_impl = (librados::IoCtxImpl *)io;
  list<string> ls;
  std::string pool_name;

  // 统计接口按池名索引，先将上下文中的池编号反查为名称。
  int err = io_ctx_impl->client->pool_get_name(io_ctx_impl->get_id(), &pool_name);
  // 反查失败就退出，不能用空名继续筛选统计。
  if (err) {
    tracepoint(librados, rados_ioctx_pool_stat_exit, err, stats);
    return err;
  }
  // 只请求当前池，返回的 per_pool 决定用量统计口径。
  ls.push_back(pool_name);

  map<string, ::pool_stat_t> rawresult;
  bool per_pool = false;
  // 同时接收统计映射和是否具备分池统计的标志。
  err = io_ctx_impl->client->get_pool_stats(ls, &rawresult, &per_pool);
  // 查询失败时不从映射构造输出。
  if (err) {
    tracepoint(librados, rados_ioctx_pool_stat_exit, err, stats);
    return err;
  }

  ::pool_stat_t& r = rawresult[pool_name];
  // 有分池统计时合计数据和 OMAP 分配量，否则取 PG 的对象、命中集归档和 OMAP 字节数。
  uint64_t allocated_bytes = r.get_allocated_data_bytes(per_pool) +
    r.get_allocated_omap_bytes(per_pool);
  // FIXME: raw_used_rate is unknown hence use 1.0 here
  // meaning we keep net amount aggregated over all replicas
  // Not a big deal so far since this field isn't exposed
  // 分池统计按系数 1.0 保留各副本汇总量，旧口径直接使用 PG 统计。
  uint64_t user_bytes = r.get_user_data_bytes(1.0, per_pool) +
    r.get_user_omap_bytes(1.0, per_pool);

  // KiB 字段向上取整，字节字段保留原值。
  stats->num_kb = shift_round_up(allocated_bytes, 10);
  stats->num_bytes = allocated_bytes;
  // 逻辑对象、快照克隆和副本分别计数。
  stats->num_objects = r.stats.sum.num_objects;
  stats->num_object_clones = r.stats.sum.num_object_clones;
  stats->num_object_copies = r.stats.sum.num_object_copies;
  stats->num_objects_missing_on_primary = r.stats.sum.num_objects_missing_on_primary;
  stats->num_objects_unfound = r.stats.sum.num_objects_unfound;
  // 此兼容字段把降级和位置不符的计数相加，不能当作精确去重数。
  stats->num_objects_degraded =
    r.stats.sum.num_objects_degraded +
    r.stats.sum.num_objects_misplaced; // FIXME: this is imprecise
  // 分别保留读写次数和对应的 KiB 流量。
  stats->num_rd = r.stats.sum.num_rd;
  stats->num_rd_kb = r.stats.sum.num_rd_kb;
  stats->num_wr = r.stats.sum.num_wr;
  stats->num_wr_kb = r.stats.sum.num_wr_kb;
  stats->num_user_bytes = user_bytes;
  // 压缩前大小、压缩后大小和实际分配量分别取自存储统计。
  stats->compressed_bytes_orig = r.store_stats.data_compressed_original;
  stats->compressed_bytes = r.store_stats.data_compressed;
  stats->compressed_bytes_alloc = r.store_stats.data_compressed_allocated;

  tracepoint(librados, rados_ioctx_pool_stat_exit, 0, stats);
  return 0;
}
LIBRADOS_C_API_DEFAULT(rados_ioctx_pool_stat, 14.2.0);

// 用新统计接口服务旧版 ABI，避免向旧结构尾部越界写入。
extern "C" int LIBRADOS_C_API_BASE_F(rados_ioctx_pool_stat)(
    rados_ioctx_t io, struct __librados_base::rados_pool_stat_t *stats)
{
  struct rados_pool_stat_t new_stats;
  // 先用完整的新结构接收结果，失败时不复制任何字段。
  int r = LIBRADOS_C_API_DEFAULT_F(rados_ioctx_pool_stat)(io, &new_stats);
  if (r < 0) {
    return r;
  }

  // 只交付旧版定义的字段，省去用户字节和压缩统计。
  stats->num_bytes = new_stats.num_bytes;
  stats->num_kb = new_stats.num_kb;
  stats->num_objects = new_stats.num_objects;
  stats->num_object_clones = new_stats.num_object_clones;
  stats->num_object_copies = new_stats.num_object_copies;
  stats->num_objects_missing_on_primary = new_stats.num_objects_missing_on_primary;
  stats->num_objects_unfound = new_stats.num_objects_unfound;
  stats->num_objects_degraded = new_stats.num_objects_degraded;
  stats->num_rd = new_stats.num_rd;
  stats->num_rd_kb = new_stats.num_rd_kb;
  stats->num_wr = new_stats.num_wr;
  stats->num_wr_kb = new_stats.num_wr_kb;
  return 0;
}
LIBRADOS_C_API_BASE(rados_ioctx_pool_stat);

// 借用操作上下文所属客户端的配置，不另建配置副本。
extern "C" rados_config_t LIBRADOS_C_API_DEFAULT_F(rados_ioctx_cct)(
  rados_ioctx_t io)
{
  tracepoint(librados, rados_ioctx_cct_enter, io);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  rados_config_t retval = (rados_config_t)ctx->client->cct;
  tracepoint(librados, rados_ioctx_cct_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_cct);

// 传零恢复 CEPH_NOSNAP，选中历史快照时普通异步写会在入队前返回 -EROFS。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_ioctx_snap_set_read)(
  rados_ioctx_t io,
  rados_snap_t seq)
{
  tracepoint(librados, rados_ioctx_snap_set_read_enter, io, seq);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  ctx->set_snap_read((snapid_t)seq);
  tracepoint(librados, rados_ioctx_snap_set_read_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_snap_set_read);

// 为后续自管理快照写入设置序列号和快照集合。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_ioctx_selfmanaged_snap_set_write_ctx)(
  rados_ioctx_t io,
  rados_snap_t seq,
  rados_snap_t *snaps,
  int num_snaps)
{
  tracepoint(librados, rados_ioctx_selfmanaged_snap_set_write_ctx_enter, io, seq, snaps, num_snaps);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  vector<snapid_t> snv;
  snv.resize(num_snaps);
  // 按输入次序逐项转换编号，本层不排序也不去重。
  for (int i=0; i<num_snaps; i++) {
    snv[i] = (snapid_t)snaps[i];
  }
  // 校验失败返回 -EINVAL 并保留原 snapc，成功也不会切换读快照。
  int retval = ctx->set_snap_write_context((snapid_t)seq, snv);
  tracepoint(librados, rados_ioctx_selfmanaged_snap_set_write_ctx_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_selfmanaged_snap_set_write_ctx);

// 从指定字节偏移同步写入对象的一段数据。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_write)(
  rados_ioctx_t io,
  const char *o,
  const char *buf,
  size_t len,
  uint64_t off)
{
  tracepoint(librados, rados_write_enter, io, o, buf, len, off);
  // 在复制输入前拒绝超过单次写入上限的长度。
  if (len > UINT_MAX/2)
    return -E2BIG;
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  bufferlist bl;
  // 复制恰好 len 字节，内容可以包含零字节。
  bl.append(buf, len);
  // 等待上下文返回本次写入结果，偏移由 off 指定。
  int retval = ctx->write(oid, bl, len, off);
  tracepoint(librados, rados_write_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write);

// 将数据同步追加到对象末尾。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_append)(
  rados_ioctx_t io,
  const char *o,
  const char *buf,
  size_t len)
{
  tracepoint(librados, rados_append_enter, io, o, buf, len);
  // 过长的追加请求在分配数据副本之前失败。
  if (len > UINT_MAX/2)
    return -E2BIG;
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  bufferlist bl;
  // 只复制本次追加的内容，末尾位置由追加操作确定。
  bl.append(buf, len);
  int retval = ctx->append(oid, bl, len);
  tracepoint(librados, rados_append_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_append);

// 用输入的完整内容替换对象，旧尾部不会保留。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_write_full)(
  rados_ioctx_t io,
  const char *o,
  const char *buf,
  size_t len)
{
  tracepoint(librados, rados_write_full_enter, io, o, buf, len);
  // 整对象覆盖也受单次输入长度上限约束。
  if (len > UINT_MAX/2)
    return -E2BIG;
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  bufferlist bl;
  // 按给定字节数构造新内容，覆盖接口无需传偏移。
  bl.append(buf, len);
  int retval = ctx->write_full(oid, bl);
  tracepoint(librados, rados_write_full_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_full);

// 从指定偏移重复写入模式数据。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_writesame)(
  rados_ioctx_t io,
  const char *o,
  const char *buf,
  size_t data_len,
  size_t write_len,
  uint64_t off)
{
  tracepoint(librados, rados_writesame_enter, io, o, buf, data_len, write_len, off);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  bufferlist bl;
  // 仅复制 data_len 字节的模式，write_len 指定总覆盖字节数。
  bl.append(buf, data_len);
  int retval = ctx->writesame(oid, bl, write_len, off);
  tracepoint(librados, rados_writesame_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_writesame);

// 将对象长度调整为 size 字节。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_trunc)(
  rados_ioctx_t io,
  const char *o,
  uint64_t size)
{
  tracepoint(librados, rados_trunc_enter, io, o, size);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  int retval = ctx->trunc(oid, size);
  tracepoint(librados, rados_trunc_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_trunc);

// 在当前池和命名空间内同步删除指定对象。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_remove)(
  rados_ioctx_t io,
  const char *o)
{
  tracepoint(librados, rados_remove_enter, io, o);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  int retval = ctx->remove(oid);
  tracepoint(librados, rados_remove_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_remove);

// 从指定偏移同步读取，成功返回实际读到的字节数。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_read)(
  rados_ioctx_t io,
  const char *o,
  char *buf,
  size_t len,
  uint64_t off)
{
  tracepoint(librados, rados_read_enter, io, o, buf, len, off);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  int ret;
  object_t oid(o);

  bufferlist bl;
  // 用调用方缓冲区构造非拥有型存储，使读取可直接填入目标地址。
  bufferptr bp = buffer::create_static(len, buf);
  bl.push_back(bp);

  // 读失败时保留错误码，只有成功路径才检查返回数据。
  ret = ctx->read(oid, bl, len, off);
  if (ret >= 0) {
    // 结果超过可用容量时拒绝复制，防止越界。
    if (bl.length() > len) {
      tracepoint(librados, rados_read_exit, -ERANGE, NULL);
      return -ERANGE;
    }
    // 底层若换用了其他存储才需要补做一次复制。
    if (!bl.is_provided_buffer(buf))
      bl.begin().copy(bl.length(), buf);
    // 短读时以实际返回长度为准。
    ret = bl.length();    // hrm :/
  }

  tracepoint(librados, rados_read_exit, ret, buf);
  return ret;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_read);

// 请求对指定字节区间分块计算校验和。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_checksum)(
  rados_ioctx_t io, const char *o,
  rados_checksum_type_t type,
  const char *init_value, size_t init_value_len,
  size_t len, uint64_t off, size_t chunk_size,
  char *pchecksum, size_t checksum_len)
{
  tracepoint(librados, rados_checksum_enter, io, o, type, init_value,
	     init_value_len, len, off, chunk_size);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);

  bufferlist init_value_bl;
  // 初始值按二进制长度封装，保留其中的零字节。
  init_value_bl.append(init_value, init_value_len);

  bufferlist checksum_bl;

  // 转换校验算法编号，并将范围与分块大小一并下传。
  int retval = ctx->checksum(oid, get_checksum_op_type(type), init_value_bl,
			     len, off, chunk_size, &checksum_bl);
  // 计算成功后才检查编码结果能否完整放入输出区。
  if (retval >= 0) {
    // 缓冲区不足返回范围错误，避免截断校验结果。
    if (checksum_bl.length() > checksum_len) {
      tracepoint(librados, rados_checksum_exit, -ERANGE, NULL, 0);
      return -ERANGE;
    }

    // 复制完整编码，函数返回值仍是操作状态。
    checksum_bl.begin().copy(checksum_bl.length(), pchecksum);
  }
  tracepoint(librados, rados_checksum_exit, retval, pchecksum, checksum_len);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_checksum);

// 查询该上下文记录的最近版本，单笔异步请求应查自己的完成对象。
extern "C" uint64_t LIBRADOS_C_API_DEFAULT_F(rados_get_last_version)(
  rados_ioctx_t io)
{
  tracepoint(librados, rados_get_last_version_enter, io);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  uint64_t retval = ctx->last_version();
  tracepoint(librados, rados_get_last_version_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_get_last_version);

// 按名称创建池，沿用客户端的默认建池参数。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_pool_create)(
  rados_t cluster,
  const char *name)
{
  tracepoint(librados, rados_pool_create_enter, cluster, name);
  librados::RadosClient *radosp = (librados::RadosClient *)cluster;
  string sname(name);
  int retval = radosp->pool_create(sname);
  tracepoint(librados, rados_pool_create_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_pool_create);

// 兼容带所有者编号的建池接口，仅接受默认编号。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_pool_create_with_auid)(
  rados_t cluster,
  const char *name,
  uint64_t auid)
{
  tracepoint(librados, rados_pool_create_with_auid_enter, cluster, name, auid);
  librados::RadosClient *radosp = (librados::RadosClient *)cluster;
  string sname(name);
  int retval = 0;
  // 非默认编号直接报参数错误，避免静默忽略所有者要求。
  if (auid != CEPH_AUTH_UID_DEFAULT) {
    retval = -EINVAL;
  } else {
    // 默认编号退化为普通按名建池。
    retval = radosp->pool_create(sname);
  }
  tracepoint(librados, rados_pool_create_with_auid_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_pool_create_with_auid);

// 创建池时显式传入 CRUSH 放置规则编号。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_pool_create_with_crush_rule)(
  rados_t cluster,
  const char *name,
  __u8 crush_rule_num)
{
  tracepoint(librados, rados_pool_create_with_crush_rule_enter, cluster, name, crush_rule_num);
  librados::RadosClient *radosp = (librados::RadosClient *)cluster;
  string sname(name);
  int retval = radosp->pool_create(sname, crush_rule_num);
  tracepoint(librados, rados_pool_create_with_crush_rule_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_pool_create_with_crush_rule);

// 兼容同时指定所有者和放置规则的建池请求。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_pool_create_with_all)(
  rados_t cluster,
  const char *name,
  uint64_t auid,
  __u8 crush_rule_num)
{
  tracepoint(librados, rados_pool_create_with_all_enter, cluster, name, auid, crush_rule_num);
  librados::RadosClient *radosp = (librados::RadosClient *)cluster;
  string sname(name);
  int retval = 0;
  // 先拒绝不支持的所有者编号，再按指定规则创建池。
  if (auid != CEPH_AUTH_UID_DEFAULT) {
    retval = -EINVAL;
  } else {
    retval = radosp->pool_create(sname, crush_rule_num);
  }
  tracepoint(librados, rados_pool_create_with_all_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_pool_create_with_all);

// 通过池编号查询所属的基础层池。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_pool_get_base_tier)(
  rados_t cluster,
  int64_t pool_id,
  int64_t* base_tier)
{
  tracepoint(librados, rados_pool_get_base_tier_enter, cluster, pool_id);
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  int retval = client->pool_get_base_tier(pool_id, base_tier);
  tracepoint(librados, rados_pool_get_base_tier_exit, retval, *base_tier);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_pool_get_base_tier);

// 将按名称删除池的请求交给客户端并返回执行结果。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_pool_delete)(
  rados_t cluster,
  const char *pool_name)
{
  tracepoint(librados, rados_pool_delete_enter, cluster, pool_name);
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  int retval = client->pool_delete(pool_name);
  tracepoint(librados, rados_pool_delete_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_pool_delete);

// 旧版设置所有者的入口固定返回不支持，不修改池。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_ioctx_pool_set_auid)(
  rados_ioctx_t io,
  uint64_t auid)
{
  tracepoint(librados, rados_ioctx_pool_set_auid_enter, io, auid);
  int retval = -EOPNOTSUPP;
  tracepoint(librados, rados_ioctx_pool_set_auid_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_pool_set_auid);

// 旧版查询所有者的入口不填充输出参数。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_ioctx_pool_get_auid)(
  rados_ioctx_t io,
  uint64_t *auid)
{
  tracepoint(librados, rados_ioctx_pool_get_auid_enter, io);
  int retval = -EOPNOTSUPP;
  tracepoint(librados, rados_ioctx_pool_get_auid_exit, retval, *auid);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_pool_get_auid);

// 未启用覆盖写的纠删码池要求对齐追加，此旧接口在查询失败时也返回零。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_ioctx_pool_requires_alignment)(
  rados_ioctx_t io)
{
  tracepoint(librados, rados_ioctx_pool_requires_alignment_enter, io);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  int retval = ctx->client->pool_requires_alignment(ctx->get_id());
  tracepoint(librados, rados_ioctx_pool_requires_alignment_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_pool_requires_alignment);

// 将查询状态与是否需要对齐分开返回。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_ioctx_pool_requires_alignment2)(
  rados_ioctx_t io,
  int *req)
{
  tracepoint(librados, rados_ioctx_pool_requires_alignment_enter2, io);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  bool requires_alignment;
  // 客户端从 OSDMap 查池，池不存在时返回 -ENOENT，未填充局部布尔值。
  int retval = ctx->client->pool_requires_alignment2(ctx->get_id(), 
  	&requires_alignment);
  tracepoint(librados, rados_ioctx_pool_requires_alignment_exit2, retval, 
  	requires_alignment);
  // 这里只判断输出指针，调用方须先检查查询状态再使用该值。
  if (req)
    *req = requires_alignment;
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_pool_requires_alignment2);

// 返回池的条带宽度（字节），旧接口将查询错误折为零。
extern "C" uint64_t LIBRADOS_C_API_DEFAULT_F(rados_ioctx_pool_required_alignment)(
  rados_ioctx_t io)
{
  tracepoint(librados, rados_ioctx_pool_required_alignment_enter, io);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  uint64_t retval = ctx->client->pool_required_alignment(ctx->get_id());
  tracepoint(librados, rados_ioctx_pool_required_alignment_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_pool_required_alignment);

// 通过输出参数交付对齐字节数，返回值单独报告查询状态。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_ioctx_pool_required_alignment2)(
  rados_ioctx_t io,
  uint64_t *alignment)
{
  tracepoint(librados, rados_ioctx_pool_required_alignment_enter2, io);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  int retval = ctx->client->pool_required_alignment2(ctx->get_id(),
  	alignment);
  tracepoint(librados, rados_ioctx_pool_required_alignment_exit2, retval, 
  	*alignment);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_pool_required_alignment2);

// 为后续对象放置设置定位键。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_ioctx_locator_set_key)(
  rados_ioctx_t io,
  const char *key)
{
  tracepoint(librados, rados_ioctx_locator_set_key_enter, io, key);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  // 非空指针复制键内容，空指针清空覆盖键以恢复默认定位。
  if (key)
    ctx->oloc.key = key;
  else
    ctx->oloc.key = "";
  tracepoint(librados, rados_ioctx_locator_set_key_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_locator_set_key);

// 切换此上下文后续对象操作使用的命名空间。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_ioctx_set_namespace)(
  rados_ioctx_t io,
  const char *nspace)
{
  tracepoint(librados, rados_ioctx_set_namespace_enter, io, nspace);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  // 传空指针会重置到默认的空命名空间。
  if (nspace)
    ctx->oloc.nspace = nspace;
  else
    ctx->oloc.nspace = "";
  tracepoint(librados, rados_ioctx_set_namespace_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_set_namespace);

// 读取当前命名空间，成功返回名称的字节数。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_ioctx_get_namespace)(
  rados_ioctx_t io,
  char *s,
  unsigned maxlen)
{
  tracepoint(librados, rados_ioctx_get_namespace_enter, io, maxlen);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  auto length = ctx->oloc.nspace.length();
  // 为终止符预留一字节，空间不足时不写出部分名称。
  if (length >= maxlen) {
    tracepoint(librados, rados_ioctx_get_namespace_exit, -ERANGE, "");
    return -ERANGE;
  }
  strcpy(s, ctx->oloc.nspace.c_str());
  int retval = (int)length;
  tracepoint(librados, rados_ioctx_get_namespace_exit, retval, s);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_get_namespace);

// 借出创建此上下文的集群句柄，不增加客户端实例。
extern "C" rados_t LIBRADOS_C_API_DEFAULT_F(rados_ioctx_get_cluster)(
  rados_ioctx_t io)
{
  tracepoint(librados, rados_ioctx_get_cluster_enter, io);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  rados_t retval = (rados_t)ctx->client;
  tracepoint(librados, rados_ioctx_get_cluster_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_get_cluster);

// 取出上下文绑定的池编号，无需重新解析池名。
extern "C" int64_t LIBRADOS_C_API_DEFAULT_F(rados_ioctx_get_id)(
  rados_ioctx_t io)
{
  tracepoint(librados, rados_ioctx_get_id_enter, io);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  int64_t retval = ctx->get_id();
  tracepoint(librados, rados_ioctx_get_id_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_get_id);

// 按上下文的池编号查询当前名称。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_ioctx_get_pool_name)(
  rados_ioctx_t io,
  char *s,
  unsigned maxlen)
{
  tracepoint(librados, rados_ioctx_get_pool_name_enter, io, maxlen);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  std::string pool_name;

  // 反查失败时透传错误，跳过后续字符串复制。
  int err = ctx->client->pool_get_name(ctx->get_id(), &pool_name);
  if (err) {
    tracepoint(librados, rados_ioctx_get_pool_name_exit, err, "");
    return err;
  }
  // 必须同时容纳名称和终止符，返回长度只计名称。
  if (pool_name.length() >= maxlen) {
    tracepoint(librados, rados_ioctx_get_pool_name_exit, -ERANGE, "");
    return -ERANGE;
  }
  strcpy(s, pool_name.c_str());
  int retval = pool_name.length();
  tracepoint(librados, rados_ioctx_get_pool_name_exit, retval, s);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_get_pool_name);

// snaps

// 在当前池创建命名快照，等待客户端返回结果。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_ioctx_snap_create)(
  rados_ioctx_t io,
  const char *snapname)
{
  tracepoint(librados, rados_ioctx_snap_create_enter, io, snapname);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  int retval = ctx->snap_create(snapname);
  tracepoint(librados, rados_ioctx_snap_create_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_snap_create);

// 按名称删除当前池的快照。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_ioctx_snap_remove)(
  rados_ioctx_t io,
  const char *snapname)
{
  tracepoint(librados, rados_ioctx_snap_remove_enter, io, snapname);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  int retval = ctx->snap_remove(snapname);
  tracepoint(librados, rados_ioctx_snap_remove_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_snap_remove);

// 仅将指定对象回滚到命名快照中的状态。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_ioctx_snap_rollback)(
  rados_ioctx_t io,
  const char *oid,
  const char *snapname)
{
  tracepoint(librados, rados_ioctx_snap_rollback_enter, io, oid, snapname);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  int retval = ctx->rollback(oid, snapname);
  tracepoint(librados, rados_ioctx_snap_rollback_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_snap_rollback);

// Deprecated name kept for backward compatibility
// 旧回滚入口复用按池快照名恢复单个对象的实现。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_rollback)(
  rados_ioctx_t io,
  const char *oid,
  const char *snapname)
{
  return LIBRADOS_C_API_DEFAULT_F(rados_ioctx_snap_rollback)(io, oid, snapname);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_rollback);

// 为自管理快照申请编号，成功后从输出指针读取。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_ioctx_selfmanaged_snap_create)(
  rados_ioctx_t io,
  uint64_t *snapid)
{
  tracepoint(librados, rados_ioctx_selfmanaged_snap_create_enter, io);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  int retval = ctx->selfmanaged_snap_create(snapid);
  tracepoint(librados, rados_ioctx_selfmanaged_snap_create_exit, retval, *snapid);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_selfmanaged_snap_create);

// 异步申请快照编号，调用方须保留输出位置直到操作完成。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_aio_ioctx_selfmanaged_snap_create)(
  rados_ioctx_t io,
  rados_snap_t *snapid,
  rados_completion_t completion)
{
  tracepoint(librados, rados_ioctx_selfmanaged_snap_create_enter, io);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  librados::AioCompletionImpl *c = (librados::AioCompletionImpl*)completion;
  // 此接口没有同步状态返回值，结果通过传入的完成对象交付。
  ctx->aio_selfmanaged_snap_create(snapid, c);
  tracepoint(librados, rados_ioctx_selfmanaged_snap_create_exit, 0, 0);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_ioctx_selfmanaged_snap_create);

// 按编号同步移除自管理快照。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_ioctx_selfmanaged_snap_remove)(
  rados_ioctx_t io,
  uint64_t snapid)
{
  tracepoint(librados, rados_ioctx_selfmanaged_snap_remove_enter, io, snapid);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  int retval = ctx->selfmanaged_snap_remove(snapid);
  tracepoint(librados, rados_ioctx_selfmanaged_snap_remove_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_selfmanaged_snap_remove);

// 提交自管理快照删除，由完成对象报告结果。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_aio_ioctx_selfmanaged_snap_remove)(
  rados_ioctx_t io,
  rados_snap_t snapid,
  rados_completion_t completion)
{
  tracepoint(librados, rados_ioctx_selfmanaged_snap_remove_enter, io, snapid);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  librados::AioCompletionImpl *c = (librados::AioCompletionImpl*)completion;
  ctx->aio_selfmanaged_snap_remove(snapid, c);
  tracepoint(librados, rados_ioctx_selfmanaged_snap_remove_exit, 0);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_ioctx_selfmanaged_snap_remove);

// 将单个对象恢复到指定的自管理快照。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_ioctx_selfmanaged_snap_rollback)(
  rados_ioctx_t io,
  const char *oid,
  uint64_t snapid)
{
  tracepoint(librados, rados_ioctx_selfmanaged_snap_rollback_enter, io, oid, snapid);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  // 目标编号指定恢复来源，当前写快照上下文决定此次修改要保留的版本。
  int retval = ctx->selfmanaged_snap_rollback_object(oid, ctx->snapc, snapid);
  tracepoint(librados, rados_ioctx_selfmanaged_snap_rollback_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_selfmanaged_snap_rollback);

// 列出池快照，maxlen 表示可容纳的编号个数。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_ioctx_snap_list)(
  rados_ioctx_t io,
  rados_snap_t *snaps,
  int maxlen)
{
  tracepoint(librados, rados_ioctx_snap_list_enter, io, maxlen);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  vector<uint64_t> snapvec;
  // 先获取完整编号集合，查询出错时不改写数组。
  int r = ctx->snap_list(&snapvec);
  if (r < 0) {
    tracepoint(librados, rados_ioctx_snap_list_exit, r, snaps, 0);
    return r;
  }
  // 仅在数组能装下全部结果时按原顺序逐项复制。
  if ((int)snapvec.size() <= maxlen) {
    for (unsigned i=0; i<snapvec.size(); i++) {
      snaps[i] = snapvec[i];
    }
    // 成功值是写入的编号数量。
    int retval = snapvec.size();
    tracepoint(librados, rados_ioctx_snap_list_exit, retval, snaps, retval);
    return retval;
  }
  // 容量不足时返回范围错误，不交付部分列表。
  int retval = -ERANGE;
  tracepoint(librados, rados_ioctx_snap_list_exit, retval, snaps, 0);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_snap_list);

// 按池快照名称解析出数值编号。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_ioctx_snap_lookup)(
  rados_ioctx_t io,
  const char *name,
  rados_snap_t *id)
{
  tracepoint(librados, rados_ioctx_snap_lookup_enter, io, name);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  int retval = ctx->snap_lookup(name, (uint64_t *)id);
  tracepoint(librados, rados_ioctx_snap_lookup_exit, retval, *id);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_snap_lookup);

// 按编号取得池快照名称并复制为以零结尾的字符串。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_ioctx_snap_get_name)(
  rados_ioctx_t io,
  rados_snap_t id,
  char *name,
  int maxlen)
{
  tracepoint(librados, rados_ioctx_snap_get_name_enter, io, id, maxlen);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  std::string sname;
  // 查找失败时原样返回，避免把缺失快照当成空名。
  int r = ctx->snap_get_name(id, &sname);
  if (r < 0) {
    tracepoint(librados, rados_ioctx_snap_get_name_exit, r, "");
    return r;
  }
  // 名称长度不计终止符，因此等于容量也放不下。
  if ((int)sname.length() >= maxlen) {
    int retval = -ERANGE;
    tracepoint(librados, rados_ioctx_snap_get_name_exit, retval, "");
    return retval;
  }
  strncpy(name, sname.c_str(), maxlen);
  tracepoint(librados, rados_ioctx_snap_get_name_exit, 0, name);
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_snap_get_name);

// 查询给定池快照的创建时间，按 time_t 交付。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_ioctx_snap_get_stamp)(
  rados_ioctx_t io,
  rados_snap_t id,
  time_t *t)
{
  tracepoint(librados, rados_ioctx_snap_get_stamp_enter, io, id);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  int retval = ctx->snap_get_stamp(id, t);
  tracepoint(librados, rados_ioctx_snap_get_stamp_exit, retval, *t);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_ioctx_snap_get_stamp);

// 从对象的字节偏移 off 开始比较连续内容。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_cmpext)(
  rados_ioctx_t io,
  const char *o,
  const char *cmp_buf,
  size_t cmp_len,
  uint64_t off)
{
  tracepoint(librados, rados_cmpext_enter, io, o, cmp_buf, cmp_len, off);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  int ret;
  object_t oid(o);

  bufferlist cmp_bl;
  // 比较范围由输入字节数确定，零字节也参与比较。
  cmp_bl.append(cmp_buf, cmp_len);

  // 原样保留底层编码的首个不匹配位置或操作错误。
  ret = ctx->cmpext(oid, off, cmp_bl);
  tracepoint(librados, rados_cmpext_exit, ret);

  return ret;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_cmpext);

// 读取单个扩展属性的二进制值，成功返回字节数。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_getxattr)(
  rados_ioctx_t io,
  const char *o,
  const char *name,
  char *buf,
  size_t len)
{
  tracepoint(librados, rados_getxattr_enter, io, o, name, len);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  int ret;
  object_t oid(o);
  bufferlist bl;
  // 先借用用户缓冲区，使底层有机会直接填入属性数据。
  bl.push_back(buffer::create_static(len, buf));
  ret = ctx->getxattr(oid, name, bl);
  // 取值成功后再检查容量，底层错误保持原样。
  if (ret >= 0) {
    // 属性过长时不截断，调用方可以扩大容量后重读。
    if (bl.length() > len) {
      tracepoint(librados, rados_getxattr_exit, -ERANGE, buf, 0);
      return -ERANGE;
    }
    // 只有返回数据未落在原缓冲区时才需要复制。
    if (!bl.is_provided_buffer(buf))
      bl.begin().copy(bl.length(), buf);
    ret = bl.length();
  }

  tracepoint(librados, rados_getxattr_exit, ret, buf, ret);
  return ret;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_getxattr);

// 一次取得对象的扩展属性集合，并交付逐项访问的迭代器。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_getxattrs)(
  rados_ioctx_t io,
  const char *oid,
  rados_xattrs_iter_t *iter)
{
  tracepoint(librados, rados_getxattrs_enter, io, oid);
  // 迭代器拥有本次查询的结果，分配失败分支返回内存错误。
  librados::RadosXattrsIter *it = new librados::RadosXattrsIter();
  if (!it) {
    tracepoint(librados, rados_getxattrs_exit, -ENOMEM, NULL);
    return -ENOMEM;
  }
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t obj(oid);
  // 直接填充迭代器内的映射，避免引用局部集合。
  int ret = ctx->getxattrs(obj, it->attrset);
  // 查询出错时销毁尚未交付的迭代器。
  if (ret) {
    delete it;
    tracepoint(librados, rados_getxattrs_exit, ret, NULL);
    return ret;
  }
  // 成功后定位到首项，空集合的起点就是结束位置。
  it->i = it->attrset.begin();

  *iter = it;
  tracepoint(librados, rados_getxattrs_exit, 0, *iter);
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_getxattrs);

// 借出下一项的名称和值，调用方需在再次推进前用完值副本。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_getxattrs_next)(
  rados_xattrs_iter_t iter,
  const char **name,
  const char **val,
  size_t *len)
{
  tracepoint(librados, rados_getxattrs_next_enter, iter);
  librados::RadosXattrsIter *it = static_cast<librados::RadosXattrsIter*>(iter);
  // 每次调用先释放上次返回的值，即使这次已到末尾。
  if (it->val) {
    free(it->val);
    it->val = NULL;
  }
  // 结束时以空名称、空值和零长度表示，返回码仍为成功。
  if (it->i == it->attrset.end()) {
    *name = NULL;
    *val = NULL;
    *len = 0;
    tracepoint(librados, rados_getxattrs_next_exit, 0, NULL, NULL, 0);
    return 0;
  }
  // 名称指向迭代器持有的映射键。
  const std::string &s(it->i->first);
  *name = s.c_str();
  bufferlist &bl(it->i->second);
  size_t bl_len = bl.length();
  // 空属性也可返回空值指针，仍可通过非空名称区分列表结束。
  if (!bl_len) {
    // malloc(0) is not guaranteed to return a valid pointer
    *val = (char *)NULL;
  } else {
    // 为非空值分配连续副本，分配失败时游标尚未前移。
    it->val = (char*)malloc(bl_len);
    if (!it->val) {
      tracepoint(librados, rados_getxattrs_next_exit, -ENOMEM, *name, NULL, 0);
      return -ENOMEM;
    }
    // 按实际长度复制二进制内容，不额外追加终止符。
    memcpy(it->val, bl.c_str(), bl_len);
    *val = it->val;
  }
  *len = bl_len;
  // 交付当前项后才推进到下一个键。
  ++it->i;
  tracepoint(librados, rados_getxattrs_next_exit, 0, *name, *val, *len);
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_getxattrs_next);

// 销毁属性集合并释放最后一次迭代保留的值。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_getxattrs_end)(
  rados_xattrs_iter_t iter)
{
  tracepoint(librados, rados_getxattrs_end_enter, iter);
  librados::RadosXattrsIter *it = static_cast<librados::RadosXattrsIter*>(iter);
  delete it;
  tracepoint(librados, rados_getxattrs_end_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_getxattrs_end);

// 同步设置指定名称的扩展属性。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_setxattr)(
  rados_ioctx_t io,
  const char *o,
  const char *name,
  const char *buf,
  size_t len)
{
  tracepoint(librados, rados_setxattr_enter, io, o, name, buf, len);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  bufferlist bl;
  // 按显式长度复制属性值，允许包含零字节。
  bl.append(buf, len);
  int retval = ctx->setxattr(oid, name, bl);
  tracepoint(librados, rados_setxattr_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_setxattr);

// 从对象移除指定名称的扩展属性。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_rmxattr)(
  rados_ioctx_t io,
  const char *o,
  const char *name)
{
  tracepoint(librados, rados_rmxattr_enter, io, o, name);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  int retval = ctx->rmxattr(oid, name);
  tracepoint(librados, rados_rmxattr_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_rmxattr);

// 同步获取对象字节数和秒级修改时间。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_stat)(
  rados_ioctx_t io,
  const char *o,
  uint64_t *psize,
  time_t *pmtime)
{
  tracepoint(librados, rados_stat_enter, io, o);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  int retval = ctx->stat(oid, psize, pmtime);
  tracepoint(librados, rados_stat_exit, retval, psize, pmtime);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_stat);

// 使用 timespec 接收对象修改时间，保留亚秒部分。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_stat2)(
  rados_ioctx_t io,
  const char *o,
  uint64_t *psize,
  struct timespec *pmtime)
{
  tracepoint(librados, rados_stat2_enter, io, o);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  int retval = ctx->stat2(oid, psize, pmtime);
  tracepoint(librados, rados_stat2_exit, retval, psize, pmtime);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_stat2);

// 基础版本仍把旧式 TMAP 更新命令交给对象上下文。
extern "C" int LIBRADOS_C_API_BASE_F(rados_tmap_update)(
  rados_ioctx_t io,
  const char *o,
  const char *cmdbuf,
  size_t cmdbuflen)
{
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  bufferlist cmdbl;
  // 指令流按字节封装，保留其中的操作编码。
  cmdbl.append(cmdbuf, cmdbuflen);
  return ctx->tmap_update(oid, cmdbl);
}
LIBRADOS_C_API_BASE(rados_tmap_update);

// 默认版本拒绝旧式 TMAP 更新，不向集群提交。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_tmap_update)(
  rados_ioctx_t io,
  const char *o,
  const char *cmdbuf,
  size_t cmdbuflen)
{
  return -ENOTSUP;
}
LIBRADOS_C_API_DEFAULT(rados_tmap_update, 14.2.0);

// 旧版整表写入先解码头部和键值映射，再重新编码。
extern "C" int LIBRADOS_C_API_BASE_F(rados_tmap_put)(
  rados_ioctx_t io,
  const char *o,
  const char *buf,
  size_t buflen)
{
  bufferlist bl;
  bl.append(buf, buflen);

  bufferlist header;
  std::map<std::string, bufferlist> m;
  bufferlist::const_iterator bl_it = bl.begin();
  // 两段数据共用一个顺序游标，读完头部才是映射内容。
  decode(header, bl_it);
  decode(m, bl_it);

  bufferlist out_bl;
  // 依次写回头部和按映射键顺序编码的表项。
  encode(header, out_bl);
  encode(m, out_bl);

  // 用重编码后的完整内容覆盖对象。
  return LIBRADOS_C_API_DEFAULT_F(rados_write_full)(
    io, o, out_bl.c_str(), out_bl.length());
}
LIBRADOS_C_API_BASE(rados_tmap_put);

// 默认版本不再支持整表写入。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_tmap_put)(
  rados_ioctx_t io,
  const char *o,
  const char *buf,
  size_t buflen)
{
  return -EOPNOTSUPP;
}
LIBRADOS_C_API_DEFAULT(rados_tmap_put, 14.2.0);

// 基础版本从偏移零读取对象中的 TMAP 编码。
extern "C" int LIBRADOS_C_API_BASE_F(rados_tmap_get)(
  rados_ioctx_t io,
  const char *o,
  char *buf,
  size_t buflen)
{
  return LIBRADOS_C_API_DEFAULT_F(rados_read)(io, o, buf, buflen, 0);
}
LIBRADOS_C_API_BASE(rados_tmap_get);

// 默认版本不再提供旧式整表读取。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_tmap_get)(
  rados_ioctx_t io,
  const char *o,
  char *buf,
  size_t buflen)
{
  return -EOPNOTSUPP;
}
LIBRADOS_C_API_DEFAULT(rados_tmap_get, 14.2.0);

// 同步执行对象类方法，分别传递输入字节和接收输出的容量。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_exec)(
  rados_ioctx_t io,
  const char *o,
  const char *cls,
  const char *method,
  const char *inbuf,
  size_t in_len,
  char *buf,
  size_t out_len)
{
  tracepoint(librados, rados_exec_enter, io, o, cls, method, inbuf, in_len, out_len);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  bufferlist inbl, outbl;
  int ret;
  // 按长度封装方法参数后再按类名和方法名调用。
  inbl.append(inbuf, in_len);
  ret = ctx->exec(oid, cls, method, inbl, outbl);
  // 方法失败或无输出时保留原返回码。
  if (ret >= 0) {
    if (outbl.length()) {
      // 输出放不下时返回范围错误，此时方法已经执行。
      if (outbl.length() > out_len) {
	tracepoint(librados, rados_exec_exit, -ERANGE, buf, 0);
	return -ERANGE;
      }
      // 有输出时以复制的字节数作为成功返回值。
      outbl.begin().copy(outbl.length(), buf);
      ret = outbl.length();   // hrm :/
    }
  }
  tracepoint(librados, rados_exec_exit, ret, buf, ret);
  return ret;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_exec);

// 分配代表枚举起点的独立游标。
extern "C" rados_object_list_cursor LIBRADOS_C_API_DEFAULT_F(rados_object_list_begin)(
  rados_ioctx_t io)
{
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;

  hobject_t *result = new hobject_t(ctx->objecter->enumerate_objects_begin());
  return (rados_object_list_cursor)result;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_object_list_begin);

// 构造表示枚举终点的哨兵游标，也需要调用方释放。
extern "C" rados_object_list_cursor LIBRADOS_C_API_DEFAULT_F(rados_object_list_end)(
  rados_ioctx_t io)
{
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;

  hobject_t *result = new hobject_t(ctx->objecter->enumerate_objects_end());
  return (rados_object_list_cursor)result;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_object_list_end);

// 用对象排序空间的最大值判断是否遍历到末尾。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_object_list_is_end)(
  rados_ioctx_t io,
  rados_object_list_cursor cur)
{
  hobject_t *hobj = (hobject_t*)cur;
  return hobj->is_max();
}
LIBRADOS_C_API_BASE_DEFAULT(rados_object_list_is_end);

// 释放游标自身，不影响已经复制出的枚举结果。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_object_list_cursor_free)(
  rados_ioctx_t io,
  rados_object_list_cursor cur)
{
  hobject_t *hobj = (hobject_t*)cur;
  delete hobj;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_object_list_cursor_free);

// 按对象的枚举顺序比较位置，句柄地址不参与排序。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_object_list_cursor_cmp)(
  rados_ioctx_t io,
  rados_object_list_cursor lhs_cur,
  rados_object_list_cursor rhs_cur)
{
  hobject_t *lhs = (hobject_t*)lhs_cur;
  hobject_t *rhs = (hobject_t*)rhs_cur;
  return cmp(*lhs, *rhs);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_object_list_cursor_cmp);

// 在给定游标范围内同步取一批对象并更新续读位置。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_object_list)(rados_ioctx_t io,
  const rados_object_list_cursor start,
  const rados_object_list_cursor finish,
  const size_t result_item_count,
  const char *filter_buf,
  const size_t filter_buf_len,
  rados_object_list_item *result_items,
  rados_object_list_cursor *next)
{
  // 调用方要提供游标指针及其指向的可写游标。
  ceph_assert(next);

  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;

  // Zero out items so that they will be safe to free later
  // FIPS zeroization audit 20191116: this memset is not security related.
  // 清空所有结果槽，未使用的槽位不会残留旧指针。
  memset(result_items, 0, sizeof(rados_object_list_item) * result_item_count);

  bufferlist filter_bl;
  // 只有给出过滤器地址才复制过滤条件。
  if (filter_buf != nullptr) {
    filter_bl.append(filter_buf, filter_buf_len);
  }

  // 等待器一起接收错误、对象列表和下一批的起点。
  ceph::async::waiter<boost::system::error_code,
		      std::vector<librados::ListObjectImpl>,
		      hobject_t> w;
  // 以池、命名空间和游标区间限定枚举，结果上限取自数组容量。
  ctx->objecter->enumerate_objects<librados::ListObjectImpl>(
      ctx->poolid,
      ctx->oloc.nspace,
      *((hobject_t*)start),
      *((hobject_t*)finish),
      result_item_count,
      filter_bl,
      w);

  // 复用调用方预先分配的游标对象来保存续读位置。
  hobject_t *next_hobj = (hobject_t*)(*next);
  ceph_assert(next_hobj);

  // 在这里等待异步枚举交付完整的一批结果。
  auto [ec, result, next_hash] = w.wait();

  // 失败时将续读位置置为终点，调用方仍须检查负错误码。
  if (ec) {
    *next_hobj = hobject_t::get_max();
    return ceph::from_error_code(ec);
  }

  // 复制前确认下层遵守结果数量上限。
  ceph_assert(result.size() <= result_item_count);  // Don't overflow!

  int k = 0;
  // 每个对象单独复制名称、命名空间和定位键，长度分别记录。
  for (auto i = result.begin(); i != result.end(); ++i) {
    rados_object_list_item &item = result_items[k++];
    do_out_buffer(i->oid, &item.oid, &item.oid_length);
    do_out_buffer(i->nspace, &item.nspace, &item.nspace_length);
    do_out_buffer(i->locator, &item.locator, &item.locator_length);
  }

  // 使用枚举器返回的位置续读，不能从最后一个对象名自行推算。
  *next_hobj = next_hash;

  return result.size();
}
LIBRADOS_C_API_BASE_DEFAULT(rados_object_list);

// 释放枚举产生的各字段副本，数组本身仍由调用方管理。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_object_list_free)(
  const size_t result_size,
  rados_object_list_item *results)
{
  ceph_assert(results);

  // 逐槽归还三块内存，空字段也可交给释放接口。
  for (unsigned int i = 0; i < result_size; ++i) {
    LIBRADOS_C_API_DEFAULT_F(rados_buffer_free)(results[i].oid);
    LIBRADOS_C_API_DEFAULT_F(rados_buffer_free)(results[i].locator);
    LIBRADOS_C_API_DEFAULT_F(rados_buffer_free)(results[i].nspace);
  }
}
LIBRADOS_C_API_BASE_DEFAULT(rados_object_list_free);

/* list objects */

// 打开有状态的对象列表，将当前位置和批次缓存留在句柄内。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_nobjects_list_open)(
  rados_ioctx_t io,
  rados_list_ctx_t *listh)
{
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;

  tracepoint(librados, rados_nobjects_list_open_enter, io);

  // 打开时记录池、读取快照和命名空间，后续批次沿用此视图。
  Objecter::NListContext *h = new Objecter::NListContext;
  h->pool_id = ctx->poolid;
  h->pool_snap_seq = ctx->snap_seq;
  h->nspace = ctx->oloc.nspace;	// After dropping compatibility need nspace
  // 把底层枚举状态和操作上下文一起封装为列表句柄。
  *listh = (void *)new librados::ObjListCtx(ctx, h);
  tracepoint(librados, rados_nobjects_list_open_exit, 0, *listh);
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_nobjects_list_open);

// 关闭列表并销毁所持枚举状态，已借出的条目指针随之失效。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_nobjects_list_close)(
  rados_list_ctx_t h)
{
  tracepoint(librados, rados_nobjects_list_close_enter, h);
  librados::ObjListCtx *lh = (librados::ObjListCtx *)h;
  delete lh;
  tracepoint(librados, rados_nobjects_list_close_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_nobjects_list_close);

// 按哈希位置重定位列表并返回实际定位结果。
extern "C" uint32_t LIBRADOS_C_API_DEFAULT_F(rados_nobjects_list_seek)(
  rados_list_ctx_t listctx,
  uint32_t pos)
{
  librados::ObjListCtx *lh = (librados::ObjListCtx *)listctx;
  tracepoint(librados, rados_nobjects_list_seek_enter, listctx, pos);
  uint32_t r = lh->ctx->nlist_seek(lh->nlc, pos);
  tracepoint(librados, rados_nobjects_list_seek_exit, r);
  return r;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_nobjects_list_seek);

// 使用已有对象游标恢复列表位置。
extern "C" uint32_t LIBRADOS_C_API_DEFAULT_F(rados_nobjects_list_seek_cursor)(
  rados_list_ctx_t listctx,
  rados_object_list_cursor cursor)
{
  librados::ObjListCtx *lh = (librados::ObjListCtx *)listctx;

  tracepoint(librados, rados_nobjects_list_seek_cursor_enter, listctx);
  uint32_t r = lh->ctx->nlist_seek(lh->nlc, cursor);
  tracepoint(librados, rados_nobjects_list_seek_cursor_exit, r);
  return r;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_nobjects_list_seek_cursor);

// 导出当前列表位置，供后续按游标定位。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_nobjects_list_get_cursor)(
  rados_list_ctx_t listctx,
  rados_object_list_cursor *cursor)
{
  librados::ObjListCtx *lh = (librados::ObjListCtx *)listctx;

  tracepoint(librados, rados_nobjects_list_get_cursor_enter, listctx);
  *cursor = lh->ctx->nlist_get_cursor(lh->nlc);
  tracepoint(librados, rados_nobjects_list_get_cursor_exit, 0);
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_nobjects_list_get_cursor);

// 读取当前归置组的哈希位置，不能当成已遍历对象数。
extern "C" uint32_t LIBRADOS_C_API_DEFAULT_F(rados_nobjects_list_get_pg_hash_position)(
  rados_list_ctx_t listctx)
{
  librados::ObjListCtx *lh = (librados::ObjListCtx *)listctx;
  tracepoint(librados, rados_nobjects_list_get_pg_hash_position_enter, listctx);
  uint32_t retval = lh->nlc->get_pg_hash_position();
  tracepoint(librados, rados_nobjects_list_get_pg_hash_position_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_nobjects_list_get_pg_hash_position);

// 旧签名复用带长度的迭代接口，省略三个长度输出。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_nobjects_list_next)(
  rados_list_ctx_t listctx,
  const char **entry,
  const char **key,
  const char **nspace)
{
  tracepoint(librados, rados_nobjects_list_next_enter, listctx);
  uint32_t retval = rados_nobjects_list_next2(listctx, entry, key, nspace, NULL, NULL, NULL);
  tracepoint(librados, rados_nobjects_list_next_exit, 0, *entry, key, nspace);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_nobjects_list_next);

// 从批次缓存借出一项，缓存耗尽才继续向下层取数。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_nobjects_list_next2)(
  rados_list_ctx_t listctx,
  const char **entry,
  const char **key,
  const char **nspace,
  size_t *entry_size,
  size_t *key_size,
  size_t *nspace_size)
{
  tracepoint(librados, rados_nobjects_list_next2_enter, listctx);
  librados::ObjListCtx *lh = (librados::ObjListCtx *)listctx;
  Objecter::NListContext *h = lh->nlc;

  // if the list is non-empty, this method has been called before
  // 上次借出的字符串依附于队首，本次弹出后就不能继续使用。
  if (!h->list.empty())
    // so let's kill the previously-returned object
    h->list.pop_front();

  // 初次读取或上一批用尽时才请求下一批。
  if (h->list.empty()) {
    // 每次最多请求 1024 项，取数失败时直接传播错误。
    int ret = lh->ctx->nlist(lh->nlc, RADOS_LIST_MAX_ENTRIES);
    if (ret < 0) {
      tracepoint(librados, rados_nobjects_list_next2_exit, ret, NULL, NULL, NULL, NULL, NULL, NULL);
      return ret;
    }
    // 拉取成功仍无条目时用负的 ENOENT 表示遍历结束。
    if (h->list.empty()) {
      tracepoint(librados, rados_nobjects_list_next2_exit, -ENOENT, NULL, NULL, NULL, NULL, NULL, NULL);
      return -ENOENT;
    }
  }

  // 保留当前队首直到下一次推进，让返回的名称指针继续有效。
  *entry = h->list.front().oid.c_str();

  // 定位键是可选输出，没有定位键时返回空指针。
  if (key) {
    if (h->list.front().locator.size())
      *key = h->list.front().locator.c_str();
    else
      *key = NULL;
  }
  // 命名空间可单独索取，空命名空间仍以字符串返回。
  if (nspace)
    *nspace = h->list.front().nspace.c_str();

  // 三个长度独立可选，均只计内容字节。
  if (entry_size)
    *entry_size = h->list.front().oid.size();
  if (key_size)
    *key_size = h->list.front().locator.size();
  if (nspace_size)
    *nspace_size = h->list.front().nspace.size();

  tracepoint(librados, rados_nobjects_list_next2_exit, 0, entry, key, nspace,
             entry_size, key_size, nspace_size);
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_nobjects_list_next2);


/*
 * removed legacy v2 list objects stubs
 *
 * thse return -ENOTSUP where possible.
 */
// 旧版列表接口已停用，打开失败时不会生成句柄。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_objects_list_open)(
  rados_ioctx_t io,
  rados_list_ctx_t *ctx)
{
  return -ENOTSUP;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_objects_list_open);

// 旧版位置查询固定返回零，未读取实际枚举进度。
extern "C" uint32_t LIBRADOS_C_API_DEFAULT_F(rados_objects_list_get_pg_hash_position)(
  rados_list_ctx_t ctx)
{
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_objects_list_get_pg_hash_position);

// 旧版定位入口返回零，不移动任何游标。
extern "C" uint32_t LIBRADOS_C_API_DEFAULT_F(rados_objects_list_seek)(
  rados_list_ctx_t ctx,
  uint32_t pos)
{
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_objects_list_seek);

// 旧版迭代入口返回不支持，不能把它当作正常结束。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_objects_list_next)(
  rados_list_ctx_t ctx,
  const char **entry,
  const char **key)
{
  return -ENOTSUP;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_objects_list_next);

// 旧版关闭入口保留空实现以兼容已有调用。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_objects_list_close)(
  rados_list_ctx_t ctx)
{
}
LIBRADOS_C_API_BASE_DEFAULT(rados_objects_list_close);


// -------------------------
// aio

// 为一笔异步请求创建完成对象，允许分别登记 complete 和 safe 回调。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_create_completion)(
  void *cb_arg,
  rados_callback_t cb_complete,
  rados_callback_t cb_safe,
  rados_completion_t *pc)
{
  tracepoint(librados, rados_aio_create_completion_enter, cb_arg, cb_complete, cb_safe);
  // 新对象初始引用归调用方，完成标志尚未置位。
  librados::AioCompletionImpl *c = new librados::AioCompletionImpl;
  // 只安装非空回调，完成对象在自身锁下保存函数和参数。
  if (cb_complete)
    c->set_complete_callback(cb_arg, cb_complete);
  // 两个槽借用同一参数，普通写依次调用 complete 和 safe，调用方须保留参数直到回调结束。
  if (cb_safe)
    c->set_safe_callback(cb_arg, cb_safe);
  // 输出句柄供提交、等待和读取结果使用，最后由调用方释放。
  *pc = c;
  tracepoint(librados, rados_aio_create_completion_exit, 0, *pc);
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_create_completion);

// 只提供 complete 回调的创建入口也支持无回调轮询。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_create_completion2)(
  void *cb_arg,
  rados_callback_t cb_complete,
  rados_completion_t *pc)
{
  tracepoint(librados, rados_aio_create_completion2_enter, cb_arg, cb_complete);
  librados::AioCompletionImpl *c = new librados::AioCompletionImpl;
  // 回调为空时保留初始空槽，仍将完成对象交给调用方。
  if (cb_complete)
    c->set_complete_callback(cb_arg, cb_complete);
  // 用户持有初始引用，提交失败也需要归还它。
  *pc = c;
  tracepoint(librados, rados_aio_create_completion2_exit, 0, *pc);
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_create_completion2);

// 等待操作结果就绪，用户回调此时可能仍未执行完。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_wait_for_complete)(
  rados_completion_t c)
{
  tracepoint(librados, rados_aio_wait_for_complete_enter, c);
  // 条件等待会释放对象锁，醒来后持锁复查 complete，等待返回值不代表写入结果。
  int retval = ((librados::AioCompletionImpl*)c)->wait_for_complete();
  tracepoint(librados, rados_aio_wait_for_complete_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_wait_for_complete);

// 此版本的 safe 等待与 complete 共用完成标志，无需等待第二次应答。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_wait_for_safe)(
  rados_completion_t c)
{
  tracepoint(librados, rados_aio_wait_for_safe_enter, c);
  int retval = ((librados::AioCompletionImpl*)c)->wait_for_complete();
  tracepoint(librados, rados_aio_wait_for_safe_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_wait_for_safe);

// 持锁查询完成标志，返回真也可能对应一次失败的操作。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_is_complete)(
  rados_completion_t c)
{
  tracepoint(librados, rados_aio_is_complete_enter, c);
  // 状态查询不会阻塞等待应答，也不读取操作返回码。
  int retval = ((librados::AioCompletionImpl*)c)->is_complete();
  tracepoint(librados, rados_aio_is_complete_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_is_complete);

// safe 查询委托同一完成状态，不能据此判断用户回调已经返回。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_is_safe)(
  rados_completion_t c)
{
  tracepoint(librados, rados_aio_is_safe_enter, c);
  int retval = ((librados::AioCompletionImpl*)c)->is_safe();
  tracepoint(librados, rados_aio_is_safe_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_is_safe);

// 等待结果就绪且两个用户回调均已退出。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_wait_for_complete_and_cb)(
  rados_completion_t c)
{
  tracepoint(librados, rados_aio_wait_for_complete_and_cb_enter, c);
  // 回调执行器在调用结束后持锁清空两个槽并唤醒等待者，回调自身不能等待这一步。
  int retval = ((librados::AioCompletionImpl*)c)->wait_for_complete_and_cb();
  tracepoint(librados, rados_aio_wait_for_complete_and_cb_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_wait_for_complete_and_cb);

// 兼容的 safe 等待同样要求完成标志已置位且回调槽均已清空。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_wait_for_safe_and_cb)(
  rados_completion_t c)
{
  tracepoint(librados, rados_aio_wait_for_safe_and_cb_enter, c);
  int retval = ((librados::AioCompletionImpl*)c)->wait_for_safe_and_cb();
  tracepoint(librados, rados_aio_wait_for_safe_and_cb_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_wait_for_safe_and_cb);

// 非阻塞检查结果和用户回调是否都已完成。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_is_complete_and_cb)(
  rados_completion_t c)
{
  tracepoint(librados, rados_aio_is_complete_and_cb_enter, c);
  // 完成标志已置位但任一回调槽尚未清空时仍返回假。
  int retval = ((librados::AioCompletionImpl*)c)->is_complete_and_cb();
  tracepoint(librados, rados_aio_is_complete_and_cb_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_is_complete_and_cb);

// 旧接口也在同一把对象锁下检查完成标志和两个回调槽。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_is_safe_and_cb)(
  rados_completion_t c)
{
  tracepoint(librados, rados_aio_is_safe_and_cb_enter, c);
  int retval = ((librados::AioCompletionImpl*)c)->is_safe_and_cb();
  tracepoint(librados, rados_aio_is_safe_and_cb_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_is_safe_and_cb);

// 读取完成对象保存的操作结果，调用方应先确认操作已经完成。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_get_return_value)(
  rados_completion_t c)
{
  tracepoint(librados, rados_aio_get_return_value_enter, c);
  // 这里只持锁读取 rval，初始值零也可能意味着尚未收到答复。
  int retval = ((librados::AioCompletionImpl*)c)->get_return_value();
  tracepoint(librados, rados_aio_get_return_value_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_get_return_value);

// 读取这笔请求记录的对象版本，不依赖上下文最近一次同步操作。
extern "C" uint64_t LIBRADOS_C_API_DEFAULT_F(rados_aio_get_version)(
  rados_completion_t c)
{
  tracepoint(librados, rados_aio_get_version_enter, c);
  uint64_t retval = ((librados::AioCompletionImpl*)c)->get_version();
  tracepoint(librados, rados_aio_get_version_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_get_version);

// 归还调用方的完成对象引用，不发起取消也不等待回调。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_aio_release)(
  rados_completion_t c)
{
  tracepoint(librados, rados_aio_release_enter, c);
  // 普通读写由 C_aio_Complete 增持引用，有回调时 CB_AioComplete 另持一份直到清空回调槽。
  ((librados::AioCompletionImpl*)c)->put();
  tracepoint(librados, rados_aio_release_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_release);

// 在当前快照视图异步读取，用户缓冲区须一直有效到读取完成。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_read)(
  rados_ioctx_t io, const char *o,
  rados_completion_t completion,
  char *buf, size_t len, uint64_t off)
{
  tracepoint(librados, rados_aio_read_enter, io, o, completion, len, off);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  // len 超过 INT_MAX 时同步返回 -EDOM，否则下层借用 buf 并在完成时报告实际字节数或错误。
  // 成功且有数据时，连续结果按需拷回原地址，带外部目标的非连续结果报 -ERANGE。
  int retval = ctx->aio_read(oid, (librados::AioCompletionImpl*)completion,
		       buf, len, off, ctx->snap_seq);
  tracepoint(librados, rados_aio_read_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_read);

#ifdef WITH_BLKIN
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_read_traced)(
  rados_ioctx_t io, const char *o,
  rados_completion_t completion,
  char *buf, size_t len, uint64_t off,
  struct blkin_trace_info *info)
{
  tracepoint(librados, rados_aio_read_enter, io, o, completion, len, off);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  int retval = ctx->aio_read(oid, (librados::AioCompletionImpl*)completion,
                             buf, len, off, ctx->snap_seq, info);
  tracepoint(librados, rados_aio_read_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_read_traced);
#endif

// 提交一笔指定字节偏移的异步写，返回零只说明提交路径已接收。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_write)(
  rados_ioctx_t io, const char *o,
  rados_completion_t completion,
  const char *buf, size_t len, uint64_t off)
{
  tracepoint(librados, rados_aio_write_enter, io, o, completion, buf, len, off);
  // 长度超过上限直接返回错误，未登记在途写，也不会因此触发完成回调。
  if (len > UINT_MAX/2)
    return -E2BIG;
  // 从池句柄取回操作上下文，后续定位和快照检查都使用它的状态。
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  // 对象名与上下文中的池和命名空间共同确定写入目标。
  object_t oid(o);
  bufferlist bl;
  // 将 len 字节复制进请求缓冲区，异步发送不再依赖原始 buf。
  bl.append(buf, len);
  // IoCtxImpl 先拒绝历史快照写，再在写链表锁下取序号并入链，随后才向 Objecter 提交。
  int retval = ctx->aio_write(oid, (librados::AioCompletionImpl*)completion,
			bl, len, off);
  tracepoint(librados, rados_aio_write_exit, retval);
  // 快照写被拒绝时没有完成通知。返回零时，请求也可能已在发送前因池错误以 -EIO 完成。
  // C_aio_Complete 持锁写入结果，按需排队回调并摘除在途项，随后解锁供等待者读取。
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_write);

#ifdef WITH_BLKIN
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_write_traced)(
  rados_ioctx_t io, const char *o,
  rados_completion_t completion,
  const char *buf, size_t len, uint64_t off,
  struct blkin_trace_info *info)
{
  tracepoint(librados, rados_aio_write_enter, io, o, completion, buf, len, off);
  if (len > UINT_MAX/2)
    return -E2BIG;
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  bufferlist bl;
  bl.append(buf, len);
  int retval = ctx->aio_write(oid, (librados::AioCompletionImpl*)completion,
                              bl, len, off, info);
  tracepoint(librados, rados_aio_write_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_write_traced);
#endif

// 提交异步追加，末尾位置由追加操作决定。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_append)(
  rados_ioctx_t io, const char *o,
  rados_completion_t completion,
  const char *buf, size_t len)
{
  tracepoint(librados, rados_aio_append_enter, io, o, completion, buf, len);
  // 超过单次长度上限就同步拒绝，不等待异步通知。
  if (len > UINT_MAX/2)
    return -E2BIG;
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  bufferlist bl;
  // 把追加内容复制进缓冲链，提交时无需指定对象偏移。
  bl.append(buf, len);
  // 交由上下文登记在途写，完成结果通过传入的句柄返回。
  int retval = ctx->aio_append(oid, (librados::AioCompletionImpl*)completion,
			 bl, len);
  tracepoint(librados, rados_aio_append_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_append);

// 异步替换整个对象，旧对象尾部不会保留。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_write_full)(
  rados_ioctx_t io, const char *o,
  rados_completion_t completion,
  const char *buf, size_t len)
{
  tracepoint(librados, rados_aio_write_full_enter, io, o, completion, buf, len);
  // 输入过长时在建立请求副本前返回错误。
  if (len > UINT_MAX/2)
    return -E2BIG;
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  bufferlist bl;
  // 复制完整新内容，覆盖操作的长度由缓冲链确定。
  bl.append(buf, len);
  // 下层校验快照并提交，当前返回值只报告提交状态。
  int retval = ctx->aio_write_full(oid, (librados::AioCompletionImpl*)completion, bl);
  tracepoint(librados, rados_aio_write_full_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_write_full);

// 异步重复写入一个模式，分别指定模式长度和总覆盖长度。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_writesame)(
  rados_ioctx_t io, const char *o,
  rados_completion_t completion,
  const char *buf, size_t data_len,
  size_t write_len, uint64_t off)
{
  tracepoint(librados, rados_aio_writesame_enter, io, o, completion, buf,
						data_len, write_len, off);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  bufferlist bl;
  // 输入副本仅包含一份模式，无需在客户端展开整个区间。
  bl.append(buf, data_len);
  // 下层在排队前拒绝空模式、总长非模式整数倍以及超限长度。
  int retval = ctx->aio_writesame(o, (librados::AioCompletionImpl*)completion,
				  bl, write_len, off);
  tracepoint(librados, rados_aio_writesame_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_writesame);

// 异步删除当前定位信息指定的对象，删除结果由完成对象报告。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_remove)(
  rados_ioctx_t io, const char *o,
  rados_completion_t completion)
{
  tracepoint(librados, rados_aio_remove_enter, io, o, completion);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  int retval = ctx->aio_remove(oid, (librados::AioCompletionImpl*)completion);
  tracepoint(librados, rados_aio_remove_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_remove);

// 为当前上下文已登记的异步写提交一个等待请求。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_flush_async)(
  rados_ioctx_t io,
  rados_completion_t completion)
{
  tracepoint(librados, rados_aio_flush_async_enter, io, completion);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  // 链表非空时按锁内截取的序号保存等待者并增持引用，队首越过该序号或链表清空时交给执行器。
  ctx->flush_aio_writes_async((librados::AioCompletionImpl*)completion);
  tracepoint(librados, rados_aio_flush_async_exit, 0);
  // 这里返回零仅表示已安排等待，即使没有在途写，完成通知也由执行器派发。
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_flush_async);

// 同步等待取锁时已登记的写出队，范围由锁内读取的写序号划定。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_flush)(rados_ioctx_t io)
{
  tracepoint(librados, rados_aio_flush_enter, io);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  // 等待时释放链表锁，醒来复查队首序号，后来的写和用户回调不在等待条件内。
  ctx->flush_aio_writes();
  tracepoint(librados, rados_aio_flush_exit, 0);
  // 固定返回零不汇总各笔写的错误，仍要逐一查询对应完成对象。
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_flush);

// 跨越内部属性读取和用户完成通知保存单个属性的输出状态。
struct AioGetxattrData {
  // 借用用户缓冲区并让通知对象持有用户完成句柄的引用。
  AioGetxattrData(char* buf, rados_completion_t c, size_t l) :
    user_buf(buf), len(l), user_completion((librados::AioCompletionImpl*)c) {}
  // 内部读取填充的属性数据，底层可能更换实际存储。
  bufferlist bl;
  // 调用方提供的目标地址，只在完成前借用。
  char* user_buf;
  // 目标容量按字节计，决定是否能交付整个属性值。
  size_t len;
  // 在属性数据可用后才发布用户可见的结果。
  struct librados::CB_AioCompleteAndSafe user_completion;
};

// 将内部读取状态转换为属性值长度或用户可见的错误码。
static void rados_aio_getxattr_complete(rados_completion_t c, void *arg) {
  AioGetxattrData *cdata = reinterpret_cast<AioGetxattrData*>(arg);
  // 从内部完成对象读取结果，不能提前查询尚未通知的用户对象。
  int rc = LIBRADOS_C_API_DEFAULT_F(rados_aio_get_return_value)(c);
  // 底层读取失败时跳过复制，直接向用户传播错误。
  if (rc >= 0) {
    // 结果超过用户容量时改报范围错误。
    if (cdata->bl.length() > cdata->len) {
      rc = -ERANGE;
    } else {
      // 若底层已直接使用用户缓冲区，就无需重复复制。
      if (!cdata->bl.is_provided_buffer(cdata->user_buf))
	cdata->bl.begin().copy(cdata->bl.length(), cdata->user_buf);
      // 成功时用实际属性字节数替换内部状态码。
      rc = cdata->bl.length();
    }
  }
  // 先发布最终结果并调用用户回调，再释放内部引用和中转数据。
  cdata->user_completion(rc);
  reinterpret_cast<librados::AioCompletionImpl*>(c)->put();
  delete cdata;
}

// 异步读取一个属性，通过内部回调完成容量检查和结果转换。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_getxattr)(
  rados_ioctx_t io, const char *o,
  rados_completion_t completion,
  const char *name, char *buf, size_t len)
{
  tracepoint(librados, rados_aio_getxattr_enter, io, o, completion, name, len);
  // create data object to be passed to async callback
  // 将输出地址和容量保存到堆上，供函数返回后的回调使用。
  AioGetxattrData *cdata = new AioGetxattrData(buf, completion, len);
  // 未取得中转对象时没有可提交的读取请求。
  if (!cdata) {
    tracepoint(librados, rados_aio_getxattr_exit, -ENOMEM, NULL, 0);
    return -ENOMEM;
  }
  // 先提供用户内存作为接收区，这个包装不接管内存所有权。
  cdata->bl.push_back(buffer::create_static(len, buf));
  // create completion callback
  // 内部完成对象负责接收底层结果，用户句柄留到复制结束再通知。
  librados::AioCompletionImpl *c = new librados::AioCompletionImpl;
  // 绑定中转数据，内部回调负责归还此处创建的引用。
  c->set_complete_callback(cdata, rados_aio_getxattr_complete);
  // call async getxattr of IoCtx
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  // 将属性值写进中转对象持有的缓冲链，此处只返回提交状态。
  int ret = ctx->aio_getxattr(oid, c, name, cdata->bl);
  tracepoint(librados, rados_aio_getxattr_exit, ret, buf, ret);
  return ret;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_getxattr);

namespace {
// 保存整组属性的临时迭代器和用户输出位置。
struct AioGetxattrsData {
  // 提交前创建迭代器，便于直接填充其中的属性映射。
  AioGetxattrsData(rados_completion_t c, rados_xattrs_iter_t *_iter) :
    iter(_iter), user_completion((librados::AioCompletionImpl*)c) {
    it = new librados::RadosXattrsIter();
  }
  // 只回收尚未移交的迭代器，成功路径会先清空 it。
  ~AioGetxattrsData() {
    if (it) delete it;
  }
  // 内部读取期间由中转对象拥有的迭代器。
  librados::RadosXattrsIter *it;
  // 调用方用于接收句柄的地址，必须保留到完成。
  rados_xattrs_iter_t *iter;
  // 持有用户完成对象，确保成功交付或失败通知时仍可访问。
  struct librados::CB_AioCompleteAndSafe user_completion;
};
}

// 在发布用户完成状态之前决定迭代器的归属。
static void rados_aio_getxattrs_complete(rados_completion_t c, void *arg) {
  AioGetxattrsData *cdata = reinterpret_cast<AioGetxattrsData*>(arg);
  // 读取内部操作结果，失败时不向用户输出迭代器。
  int rc = LIBRADOS_C_API_DEFAULT_F(rados_aio_get_return_value)(c);
  if (rc) {
    // 原样通知错误，未移交的迭代器由中转对象析构时释放。
    cdata->user_completion(rc);
  } else {
    // 定位首项并写出句柄，用户回调可立即开始遍历。
    cdata->it->i = cdata->it->attrset.begin();
    *cdata->iter = cdata->it;
    // 清空内部所有权，防止回调或后续清理重复删除迭代器。
    cdata->it = 0;
    cdata->user_completion(0);
  }
  // 两条路径都归还内部完成引用并销毁中转数据。
  reinterpret_cast<librados::AioCompletionImpl*>(c)->put();
  delete cdata;
}

// 异步获取对象的所有扩展属性，成功后由用户关闭迭代器。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_getxattrs)(
  rados_ioctx_t io, const char *oid,
  rados_completion_t completion,
  rados_xattrs_iter_t *iter)
{
  tracepoint(librados, rados_aio_getxattrs_enter, io, oid, completion);
  // create data object to be passed to async callback
  // 保存输出槽地址并预先分配结果集合。
  AioGetxattrsData *cdata = new AioGetxattrsData(completion, iter);
  // 中转对象为空时提前返回内存错误，不登记回调。
  if (!cdata) {
    tracepoint(librados, rados_getxattrs_exit, -ENOMEM, NULL);
    return -ENOMEM;
  }
  // create completion callback
  // 单独建立内部完成对象，确保集合准备好后才交付句柄。
  librados::AioCompletionImpl *c = new librados::AioCompletionImpl;
  c->set_complete_callback(cdata, rados_aio_getxattrs_complete);
  // call async getxattrs of IoCtx
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t obj(oid);
  // 下层仅在成功时将临时映射中的属性复制到迭代器，成功和失败都由本层回调收尾。
  int ret = ctx->aio_getxattrs(obj, c, cdata->it->attrset);
  tracepoint(librados, rados_aio_getxattrs_exit, ret, cdata->it);
  return ret;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_getxattrs);

// 异步设置扩展属性，结果随写操作完成通知返回。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_setxattr)(
  rados_ioctx_t io, const char *o,
  rados_completion_t completion,
  const char *name, const char *buf, size_t len)
{
  tracepoint(librados, rados_aio_setxattr_enter, io, o, completion, name, buf, len);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  bufferlist bl;
  // 在提交前复制属性值，不借用调用方的输入内存。
  bl.append(buf, len);
  // 通过复合写路径提交，快照视图下可能同步返回只读错误。
  int retval = ctx->aio_setxattr(oid, (librados::AioCompletionImpl*)completion, name, bl);
  tracepoint(librados, rados_aio_setxattr_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_setxattr);

// 异步移除指定属性，先检查提交状态再等待操作结果。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_rmxattr)(
  rados_ioctx_t io, const char *o,
  rados_completion_t completion,
  const char *name)
{
  tracepoint(librados, rados_aio_rmxattr_enter, io, o, completion, name);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  int retval = ctx->aio_rmxattr(oid, (librados::AioCompletionImpl*)completion, name);
  tracepoint(librados, rados_aio_rmxattr_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_rmxattr);

// 异步获取对象大小和秒级修改时间，输出地址须保留到完成。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_stat)(
  rados_ioctx_t io, const char *o,
  rados_completion_t completion,
  uint64_t *psize, time_t *pmtime)
{
  tracepoint(librados, rados_aio_stat_enter, io, o, completion);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  int retval = ctx->aio_stat(oid, (librados::AioCompletionImpl*)completion,
		       psize, pmtime);
  tracepoint(librados, rados_aio_stat_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_stat);

// 异步查询对象状态，用 timespec 接收更精细的修改时间。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_stat2)(
  rados_ioctx_t io, const char *o,
  rados_completion_t completion,
  uint64_t *psize, struct timespec *pmtime)
{
  tracepoint(librados, rados_aio_stat2_enter, io, o, completion);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  int retval = ctx->aio_stat2(oid, (librados::AioCompletionImpl*)completion,
		       psize, pmtime);
  tracepoint(librados, rados_aio_stat2_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_stat2);

// 异步比较指定偏移处的对象内容，比较结果从完成对象取得。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_cmpext)(
  rados_ioctx_t io, const char *o,
  rados_completion_t completion, const char *cmp_buf,
  size_t cmp_len, uint64_t off)
{
  tracepoint(librados, rados_aio_cmpext_enter, io, o, completion, cmp_buf,
	     cmp_len, off);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  int retval = ctx->aio_cmpext(oid, (librados::AioCompletionImpl*)completion,
			       cmp_buf, cmp_len, off);
  tracepoint(librados, rados_aio_cmpext_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_cmpext);

// 尝试按完成对象中的事务编号取消请求，无法据此断定远端未执行。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_cancel)(
  rados_ioctx_t io,
  rados_completion_t completion)
{
  // 取消与正常应答可能竞争，原操作的最终状态仍应从完成对象读取。
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  // 普通请求命中时以 -ECANCELED 完成，拆分读则逐个取消子请求，由子请求汇总收尾。
  // 允许重试的 -EAGAIN 可让 Objecter 换号重提，按原 tid 未找到请求也可能返回零。
  return ctx->aio_cancel((librados::AioCompletionImpl*)completion);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_cancel);

// 异步执行对象类方法，输出缓冲区在完成前须保持有效。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_exec)(
  rados_ioctx_t io, const char *o,
  rados_completion_t completion,
  const char *cls, const char *method,
  const char *inbuf, size_t in_len,
  char *buf, size_t out_len)
{
  tracepoint(librados, rados_aio_exec_enter, io, o, completion);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  bufferlist inbl;
  // 输入按字节复制，输出地址和容量交给下层在完成时使用。
  inbl.append(inbuf, in_len);
  int retval = ctx->aio_exec(oid, (librados::AioCompletionImpl*)completion,
		       cls, method, inbl, buf, out_len);
  tracepoint(librados, rados_aio_exec_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_exec);

// 将旧版对象监听接口适配为 C 函数回调。
struct C_WatchCB : public librados::WatchCtx {
  // 接收操作码和版本的用户函数。
  rados_watchcb_t wcb;
  // 原样传回用户的私有参数，适配器不管理其生命周期。
  void *arg;
  // 注册时保存函数及其配套参数，供后续多次通知使用。
  C_WatchCB(rados_watchcb_t _wcb, void *_arg) : wcb(_wcb), arg(_arg) {}
  // 旧协议路径传入的操作码和版本均为零，回调返回后由下层自动应答。
  void notify(uint8_t opcode, uint64_t ver, bufferlist& bl) override {
    wcb(opcode, ver, arg);
  }
};

// 建立旧版对象监听，通过 handle 返回取消监听所需的标识。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_watch)(
  rados_ioctx_t io, const char *o, uint64_t ver,
  uint64_t *handle,
  rados_watchcb_t watchcb, void *arg)
{
  tracepoint(librados, rados_watch_enter, io, o, ver, watchcb, arg);
  uint64_t *cookie = handle;
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  // 为长期监听分配回调适配器，不能引用本次调用的栈对象。
  C_WatchCB *wc = new C_WatchCB(watchcb, arg);
  // 最后的真值让内部监听记录管理适配器，注册失败时下层撤销监听并清零句柄。
  int retval = ctx->watch(oid, cookie, wc, NULL, true);
  tracepoint(librados, rados_watch_exit, retval, *handle);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_watch);

// 将带通知标识、消息正文和可选错误处理的监听接口适配到 C。
struct C_WatchCB2 : public librados::WatchCtx2 {
  // 用户提供的通知处理函数。
  rados_watchcb2_t wcb;
  // 可省略的监听错误回调，与正常通知分开派发。
  rados_watcherrcb_t errcb;
  // 两种回调共用的用户参数，在监听期间由调用方维护。
  void *arg;
  // 保存两类回调及其共同参数，等待监听事件触发。
  C_WatchCB2(rados_watchcb2_t _wcb,
	     rados_watcherrcb_t _errcb,
	     void *_arg) : wcb(_wcb), errcb(_errcb), arg(_arg) {}
  // 保留通知编号和监听标识，便于接收方针对本次通知应答。
  void handle_notify(uint64_t notify_id,
		     uint64_t cookie,
		     uint64_t notifier_gid,
		     bufferlist& bl) override {
    // 消息正文借自本次通知的缓冲链，异步留用需要另行复制。
    wcb(arg, notify_id, cookie, notifier_gid, bl.c_str(), bl.length());
  }
  // 监听出现错误时仅调用已登记的错误处理函数。
  void handle_error(uint64_t cookie, int err) override {
    if (errcb)
      errcb(arg, cookie, err);
  }
};

// 同步建立对象监听，timeout 以秒指定断连后的监听保留时间。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_watch3)(
  rados_ioctx_t io, const char *o, uint64_t *handle,
  rados_watchcb2_t watchcb,
  rados_watcherrcb_t watcherrcb,
  uint32_t timeout,
  void *arg)
{
  tracepoint(librados, rados_watch3_enter, io, o, handle, watchcb, timeout, arg);
  int ret;
  // 缺少正常通知函数、对象名或句柄输出地址时不创建监听。
  if (!watchcb || !o || !handle) {
    ret = -EINVAL;
  } else {
    uint64_t *cookie = handle;
    librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
    object_t oid(o);
    // 校验通过才分配适配器，错误回调允许为空。
    C_WatchCB2 *wc = new C_WatchCB2(watchcb, watcherrcb, arg);
    // 使用新版回调槽并由内部监听记录持有适配器。
    ret = ctx->watch(oid, cookie, NULL, wc, timeout, true);
  }
  tracepoint(librados, rados_watch3_exit, ret, handle ? *handle : 0);
  return ret;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_watch3);

// 未显式指定超时的入口向新版接口传零。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_watch2)(
  rados_ioctx_t io, const char *o, uint64_t *handle,
  rados_watchcb2_t watchcb,
  rados_watcherrcb_t watcherrcb,
  void *arg)
{
  return LIBRADOS_C_API_DEFAULT_F(rados_watch3)(
    io, o, handle, watchcb, watcherrcb, 0, arg);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_watch2);

// 异步注册对象监听，注册完成和以后收到通知是两类事件。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_watch2)(
  rados_ioctx_t io, const char *o,
  rados_completion_t completion,
  uint64_t *handle,
  rados_watchcb2_t watchcb,
  rados_watcherrcb_t watcherrcb,
  uint32_t timeout, void *arg)
{
  tracepoint(librados, rados_aio_watch2_enter, io, o, completion, handle, watchcb, timeout, arg);
  int ret;
  // 异步入口还需要完成对象，参数不全时立即报错。
  if (!completion || !watchcb || !o || !handle) {
    ret = -EINVAL;
  } else {
    uint64_t *cookie = handle;
    librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
    object_t oid(o);
    librados::AioCompletionImpl *c =
      reinterpret_cast<librados::AioCompletionImpl*>(completion);
    // 适配器随监听记录存活，注册请求结束后仍可能接收通知。
    C_WatchCB2 *wc = new C_WatchCB2(watchcb, watcherrcb, arg);
    // 下层先写出标识，注册失败时排队撤销监听但不清零标识，须检查完成结果。
    ret = ctx->aio_watch(oid, c, cookie, NULL, wc, timeout, true);
  }
  tracepoint(librados, rados_aio_watch2_exit, ret, handle ? *handle : 0);
  return ret;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_watch2);

// 使用默认超时提交异步监听，保留用户的通知和错误回调。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_watch)(
  rados_ioctx_t io, const char *o,
  rados_completion_t completion,
  uint64_t *handle,
  rados_watchcb2_t watchcb,
  rados_watcherrcb_t watcherrcb, void *arg)
{
  return LIBRADOS_C_API_DEFAULT_F(rados_aio_watch2)(
    io, o, completion, handle, watchcb, watcherrcb, 0, arg);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_watch);

// 旧接口仍接收对象名，实际按监听句柄取消注册。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_unwatch)(
  rados_ioctx_t io,
  const char *o,
  uint64_t handle)
{
  tracepoint(librados, rados_unwatch_enter, io, o, handle);
  uint64_t cookie = handle;
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  int retval = ctx->unwatch(cookie);
  tracepoint(librados, rados_unwatch_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_unwatch);

// 用注册时返回的标识找到并撤销长期监听。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_unwatch2)(
  rados_ioctx_t io,
  uint64_t handle)
{
  tracepoint(librados, rados_unwatch2_enter, io, handle);
  uint64_t cookie = handle;
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  int retval = ctx->unwatch(cookie);
  tracepoint(librados, rados_unwatch2_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_unwatch2);

// 异步撤销监听，通过独立完成对象交付注销结果。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_unwatch)(
  rados_ioctx_t io, uint64_t handle,
  rados_completion_t completion)
{
  tracepoint(librados, rados_aio_unwatch_enter, io, handle, completion);
  uint64_t cookie = handle;
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  librados::AioCompletionImpl *c =
    reinterpret_cast<librados::AioCompletionImpl*>(completion);
  // 找不到监听时提交仍返回零，完成对象收到 -ENOTCONN。已排队的监听回调另用 rados_watch_flush 等待。
  int retval = ctx->aio_unwatch(cookie, c);
  tracepoint(librados, rados_aio_unwatch_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_unwatch);

// 检查监听状态，负值表示异常，正常时返回经过的毫秒数加一。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_watch_check)(
  rados_ioctx_t io,
  uint64_t handle)
{
  tracepoint(librados, rados_watch_check_enter, io, handle);
  uint64_t cookie = handle;
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  // 下层按标识查找长期请求，找不到时返回未连接错误。
  int retval = ctx->watch_check(cookie);
  tracepoint(librados, rados_watch_check_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_watch_check);

// 旧通知接口沿用默认超时，不向调用方返回应答正文。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_notify)(
  rados_ioctx_t io, const char *o,
  uint64_t ver, const char *buf, int buf_len)
{
  tracepoint(librados, rados_notify_enter, io, o, ver, buf, buf_len);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  bufferlist bl;
  // 允许发送空通知，有正文时按字节数复制到自有缓冲区。
  if (buf) {
    bufferptr p = buffer::create(buf_len);
    memcpy(p.c_str(), buf, buf_len);
    bl.push_back(p);
  }
  // 传零选择默认超时，旧参数 ver 未参与通知构造。
  int retval = ctx->notify(oid, bl, 0, NULL, NULL, NULL);
  tracepoint(librados, rados_notify_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_notify);

// 同步通知对象的监听者并接收汇总应答。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_notify2)(
  rados_ioctx_t io, const char *o,
  const char *buf, int buf_len,
  uint64_t timeout_ms,
  char **reply_buffer,
  size_t *reply_buffer_len)
{
  tracepoint(librados, rados_notify2_enter, io, o, buf, buf_len, timeout_ms);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  bufferlist bl;
  // 只有给出正文地址时才封装通知负载。
  if (buf) {
    bufferptr p = buffer::create(buf_len);
    memcpy(p.c_str(), buf, buf_len);
    bl.push_back(p);
  }
  // 下层将非零毫秒超时整除一千换为秒，先等发起结果再等通知收尾。
  int ret = ctx->notify(oid, bl, timeout_ms, NULL, reply_buffer, reply_buffer_len);
  tracepoint(librados, rados_notify2_exit, ret);
  return ret;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_notify2);

// 将通知答复拆成已应答记录和超时记录两组数组。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_decode_notify_response)(
  char *reply_buffer, size_t reply_buffer_len,
  struct notify_ack_t **acks, size_t *nr_acks,
  struct notify_timeout_t **timeouts, size_t *nr_timeouts)
{
  // 缺失输入或长度为零时无法解码，直接报告参数错误。
  if (!reply_buffer || !reply_buffer_len) {
    return -EINVAL;
  }

  bufferlist bl;
  // 复制编码内容，让解码游标在稳定的缓冲链上前进。
  bl.append(reply_buffer, reply_buffer_len);

  map<pair<uint64_t,uint64_t>,bufferlist> acked;
  set<pair<uint64_t,uint64_t>> missed;
  auto iter = bl.cbegin();
  // 按协议顺序先解出带负载的应答映射，再解出未应答者集合。
  decode(acked, iter);
  decode(missed, iter);

  // 没有应答时交付空指针和零计数。
  *acks = nullptr;
  *nr_acks = acked.size();
  // 有记录才分配数组，后续由专用释放接口回收。
  if (*nr_acks) {
    *acks = new notify_ack_t[*nr_acks];
    struct notify_ack_t *ack = *acks;
    // 每项按标识和监听 cookie 配对，并单独记录正文长度。
    for (auto &[who, payload] : acked) {
      ack->notifier_id = who.first;
      ack->cookie = who.second;
      ack->payload = nullptr;
      ack->payload_len = payload.length();
      // 只有非空正文需要独立副本，不能借用局部映射中的地址。
      if (ack->payload_len) {
        ack->payload = (char *)malloc(ack->payload_len);
        memcpy(ack->payload, payload.c_str(), ack->payload_len);
      }

      ack++;
    }
  }

  // 超时记录与正常应答分开计数，任一集合都可能为空。
  *timeouts = nullptr;
  *nr_timeouts = missed.size();
  if (*nr_timeouts) {
    *timeouts = new notify_timeout_t[*nr_timeouts];
    struct notify_timeout_t *timeout = *timeouts;
    // 逐项复制未应答者的身份和监听标识，无需分配正文。
    for (auto &[notifier_id, cookie] : missed) {
      timeout->notifier_id = notifier_id;
      timeout->cookie = cookie;
      timeout++;
    }
  }

  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_decode_notify_response);


// 按解码时采用的分配方式分层释放通知结果。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_free_notify_response)(
  struct notify_ack_t *acks, size_t nr_acks,
  struct notify_timeout_t *timeouts)
{
  // 先遍历所有应答，按实际数量逐一归还非空正文。
  for (uint64_t n = 0; n < nr_acks; ++n) {
    assert(acks);
    if (acks[n].payload) {
      free(acks[n].payload);
    }
  }
  // 两组记录由数组分配，须与正文使用不同的释放方式。
  if (acks) {
    delete[] acks;
  }
  if (timeouts) {
    delete[] timeouts;
  }
}
LIBRADOS_C_API_BASE_DEFAULT(rados_free_notify_response);

// 异步发送通知，汇总答复的输出地址须保留到完成。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_notify)(
  rados_ioctx_t io, const char *o,
  rados_completion_t completion,
  const char *buf, int buf_len,
  uint64_t timeout_ms, char **reply_buffer,
  size_t *reply_buffer_len)
{
  tracepoint(librados, rados_aio_notify_enter, io, o, completion, buf, buf_len,
             timeout_ms);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  bufferlist bl;
  // 可选正文在提交前复制，发送期间无需保留原输入地址。
  if (buf) {
    bl.push_back(buffer::copy(buf, buf_len));
  }
  librados::AioCompletionImpl *c =
    reinterpret_cast<librados::AioCompletionImpl*>(completion);
  // 下层分别记录发起应答和通知收尾，在锁内保留首个负值，两者到齐才发布完成状态。
  int ret = ctx->aio_notify(oid, c, bl, timeout_ms, NULL, reply_buffer,
                            reply_buffer_len);
  tracepoint(librados, rados_aio_notify_exit, ret);
  return ret;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_notify);

// 按通知编号和监听标识回复一次对象通知。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_notify_ack)(
  rados_ioctx_t io, const char *o,
  uint64_t notify_id, uint64_t handle,
  const char *buf, int buf_len)
{
  tracepoint(librados, rados_notify_ack_enter, io, o, notify_id, handle, buf, buf_len);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  bufferlist bl;
  // 应答可不带正文，有内容时先复制指定字节数。
  if (buf) {
    bufferptr p = buffer::create(buf_len);
    memcpy(p.c_str(), buf, buf_len);
    bl.push_back(p);
  }
  // 下层向主 OSD 提交应答，此入口返回零不表示通知方已收到。
  ctx->notify_ack(oid, notify_id, handle, bl);
  tracepoint(librados, rados_notify_ack_exit, 0);
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_notify_ack);

// 等待客户端此前排入的监听回调执行完毕。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_watch_flush)(rados_t cluster)
{
  tracepoint(librados, rados_watch_flush_enter, cluster);
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  // 等待的是 Objecter 的长期请求回调队列，与上下文写序号无关。
  int retval = client->watch_flush();
  tracepoint(librados, rados_watch_flush_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_watch_flush);

// 异步等待已排队的监听回调完成。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_watch_flush)(
  rados_t cluster,
  rados_completion_t completion)
{
  tracepoint(librados, rados_aio_watch_flush_enter, cluster, completion);
  librados::RadosClient *client = (librados::RadosClient *)cluster;
  librados::AioCompletionImpl *c = (librados::AioCompletionImpl*)completion;
  // 客户端在监听回调排空后发布完成状态，再派发用户回调。
  int retval = client->async_watch_flush(c);
  tracepoint(librados, rados_aio_watch_flush_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_watch_flush);

// 提供预期对象大小和单次写入字节数，不附加分配标志。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_set_alloc_hint)(
  rados_ioctx_t io, const char *o,
  uint64_t expected_object_size,
  uint64_t expected_write_size)
{
  tracepoint(librados, rados_set_alloc_hint_enter, io, o, expected_object_size, expected_write_size);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  int retval = ctx->set_alloc_hint(oid, expected_object_size,
				   expected_write_size, 0);
  tracepoint(librados, rados_set_alloc_hint_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_set_alloc_hint);

// 发送包含额外分配标志的空间使用提示。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_set_alloc_hint2)(
  rados_ioctx_t io, const char *o,
  uint64_t expected_object_size,
  uint64_t expected_write_size,
  uint32_t flags)
{
  tracepoint(librados, rados_set_alloc_hint2_enter, io, o, expected_object_size, expected_write_size, flags);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  int retval = ctx->set_alloc_hint(oid, expected_object_size,
				   expected_write_size, flags);
  tracepoint(librados, rados_set_alloc_hint2_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_set_alloc_hint2);

// 申请对象上的命名独占锁，持有者以客户端身份和 cookie 区分。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_lock_exclusive)(
  rados_ioctx_t io, const char * o,
  const char * name, const char * cookie,
  const char * desc,
  struct timeval * duration, uint8_t flags)
{
  tracepoint(librados, rados_lock_exclusive_enter, io, o, name, cookie, desc, duration, flags);
  librados::IoCtx ctx;
  // 临时 C++ 包装持有上下文引用，以复用对象锁接口。
  librados::IoCtx::from_rados_ioctx_t(io, ctx);

  // 将描述、持续时间和锁标志交给对象锁实现，冲突由其返回。
  int retval = ctx.lock_exclusive(o, name, cookie, desc, duration, flags);
  tracepoint(librados, rados_lock_exclusive_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_lock_exclusive);

// 申请共享锁，同名共享锁用 tag 区分兼容的持有者组。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_lock_shared)(
  rados_ioctx_t io, const char * o,
  const char * name, const char * cookie,
  const char * tag, const char * desc,
  struct timeval * duration, uint8_t flags)
{
  tracepoint(librados, rados_lock_shared_enter, io, o, name, cookie, tag, desc, duration, flags);
  librados::IoCtx ctx;
  // 包装已有池上下文，锁请求沿用该上下文的对象定位信息。
  librados::IoCtx::from_rados_ioctx_t(io, ctx);

  // cookie 标识本次持有关系，tag 用于共享锁匹配。
  int retval = ctx.lock_shared(o, name, cookie, tag, desc, duration, flags);
  tracepoint(librados, rados_lock_shared_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_lock_shared);

// 释放当前客户端在指定对象和锁名下持有的锁。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_unlock)(
  rados_ioctx_t io, const char *o, const char *name,
  const char *cookie)
{
  tracepoint(librados, rados_unlock_enter, io, o, name, cookie);
  librados::IoCtx ctx;
  librados::IoCtx::from_rados_ioctx_t(io, ctx);

  // 解锁时须带上对应的 cookie，不能仅凭锁名释放其他持有者的锁。
  int retval = ctx.unlock(o, name, cookie);
  tracepoint(librados, rados_unlock_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_unlock);

// 将 C 完成句柄适配为 C++ 异步解锁请求。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_unlock)(
  rados_ioctx_t io, const char *o, const char *name,
  const char *cookie, rados_completion_t completion)
{
  tracepoint(librados, rados_aio_unlock_enter, io, o, name, cookie, completion);
  librados::IoCtx ctx;
  // 从原句柄取得临时引用，使解锁使用相同的客户端和池。
  librados::IoCtx::from_rados_ioctx_t(io, ctx);
  librados::AioCompletionImpl *comp = (librados::AioCompletionImpl*)completion;
  // 临时完成包装析构时会释放引用，先增持一次以保留调用方原引用。
  comp->get();
  librados::AioCompletion c(comp);
  // 这里只取得解锁提交状态，操作结果仍写入原完成对象。
  int retval = ctx.aio_unlock(o, name, cookie, &c);
  tracepoint(librados, rados_aio_unlock_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_unlock);

// 查询对象锁模式及持有者，将每个持有者展开成三组对应的字符串。
extern "C" ssize_t LIBRADOS_C_API_DEFAULT_F(rados_list_lockers)(
  rados_ioctx_t io, const char *o,
  const char *name, int *exclusive,
  char *tag, size_t *tag_len,
  char *clients, size_t *clients_len,
  char *cookies, size_t *cookies_len,
  char *addrs, size_t *addrs_len)
{
  tracepoint(librados, rados_list_lockers_enter, io, o, name, *tag_len, *clients_len, *cookies_len, *addrs_len);
  librados::IoCtx ctx;
  // 复用 C++ 接口取得完整持有者集合，随后统一检查输出空间。
  librados::IoCtx::from_rados_ioctx_t(io, ctx);
  std::string name_str = name;
  std::string oid = o;
  std::string tag_str;
  int tmp_exclusive;
  std::list<librados::locker_t> lockers;
  // 一并读取独占标志和共享标签，失败时不写出部分信息。
  int r = ctx.list_lockers(oid, name_str, &tmp_exclusive, &tag_str, &lockers);
  if (r < 0) {
    tracepoint(librados, rados_list_lockers_exit, r, *exclusive, "", *tag_len, *clients_len, *cookies_len, *addrs_len);
	  return r;
  }

  size_t clients_total = 0;
  size_t cookies_total = 0;
  size_t addrs_total = 0;
  list<librados::locker_t>::const_iterator it;
  // 每个持有者的客户端名、cookie 和地址各计入一个终止字节。
  for (it = lockers.begin(); it != lockers.end(); ++it) {
    clients_total += it->client.length() + 1;
    cookies_total += it->cookie.length() + 1;
    addrs_total += it->address.length() + 1;
  }

  // 在覆写长度参数前比较三组列表及标签的原始容量。
  bool too_short = ((clients_total > *clients_len) ||
                    (cookies_total > *cookies_len) ||
                    (addrs_total > *addrs_len) ||
                    (tag_str.length() + 1 > *tag_len));
  // 即使某一项不足，也回报所有缓冲区的完整字节需求。
  *clients_len = clients_total;
  *cookies_len = cookies_total;
  *addrs_len = addrs_total;
  *tag_len = tag_str.length() + 1;
  // 容量不够就整体返回，避免三组输出的条目错位。
  if (too_short) {
    tracepoint(librados, rados_list_lockers_exit, -ERANGE, *exclusive, "", *tag_len, *clients_len, *cookies_len, *addrs_len);
    return -ERANGE;
  }

  // 标签属于整把锁，只复制一次。
  strcpy(tag, tag_str.c_str());
  char *clients_p = clients;
  char *cookies_p = cookies;
  char *addrs_p = addrs;
  // 用相同的遍历顺序写入三组字段，按序号即可关联同一持有者。
  for (it = lockers.begin(); it != lockers.end(); ++it) {
    strcpy(clients_p, it->client.c_str());
    strcpy(cookies_p, it->cookie.c_str());
    strcpy(addrs_p, it->address.c_str());
    tracepoint(librados, rados_list_lockers_locker, clients_p, cookies_p, addrs_p);
    // 各自越过字符串终止符，定位下一项的起始地址。
    clients_p += it->client.length() + 1;
    cookies_p += it->cookie.length() + 1;
    addrs_p += it->address.length() + 1;
  }
  // 将锁模式规范化为 C 接口的零或一。
  if (tmp_exclusive)
    *exclusive = 1;
  else
    *exclusive = 0;

  // 成功值是持有者个数，各缓冲区的字节数已分别回填。
  int retval = lockers.size();
  tracepoint(librados, rados_list_lockers_exit, retval, *exclusive, tag, *tag_len, *clients_len, *cookies_len, *addrs_len);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_list_lockers);

// 按目标客户端及其 cookie 强制解除指定的持有关系。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_break_lock)(
  rados_ioctx_t io, const char *o,
  const char *name, const char *client,
  const char *cookie)
{
  tracepoint(librados, rados_break_lock_enter, io, o, name, client, cookie);
  librados::IoCtx ctx;
  librados::IoCtx::from_rados_ioctx_t(io, ctx);

  // 显式指定持有者身份，以区别于释放调用方自己的锁。
  int retval = ctx.break_lock(o, name, client, cookie);
  tracepoint(librados, rados_break_lock_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_break_lock);

// 为单对象复合写创建操作容器，暂不向集群发请求。
extern "C" rados_write_op_t LIBRADOS_C_API_DEFAULT_F(rados_create_write_op)()
{
  tracepoint(librados, rados_create_write_op_enter);
  // 分配失败时返回空句柄，容器还保存可选的修改时间。
  rados_write_op_t retval = new (std::nothrow) librados::ObjectOperationImpl;
  tracepoint(librados, rados_create_write_op_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_create_write_op);

// 销毁写操作容器，已提交请求的完成状态由完成对象管理。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_release_write_op)(
  rados_write_op_t write_op)
{
  tracepoint(librados, rados_release_write_op_enter, write_op);
  delete static_cast<librados::ObjectOperationImpl*>(write_op);
  tracepoint(librados, rados_release_write_op_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_release_write_op);

// 从带时间信息的写操作包装中借出内部子操作序列。
static ::ObjectOperation* to_object_operation(rados_write_op_t write_op)
{
  return &static_cast<librados::ObjectOperationImpl*>(write_op)->o;
}

// 将 C 标志转换后仅应用到最近添加的写子操作。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_set_flags)(
  rados_write_op_t write_op,
  int flags)
{
  tracepoint(librados, rados_write_op_set_flags_enter, write_op, flags);
  to_object_operation(write_op)->set_last_op_flags(get_op_flags(flags));
  tracepoint(librados, rados_write_op_set_flags_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_set_flags);

// 在当前位置插入对象版本断言，用于约束后续修改。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_assert_version)(
  rados_write_op_t write_op,
  uint64_t ver)
{
  tracepoint(librados, rados_write_op_assert_version_enter, write_op, ver);
  to_object_operation(write_op)->assert_version(ver);
  tracepoint(librados, rados_write_op_assert_version_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_assert_version);

// 用不索取元数据的状态查询检查对象是否存在。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_assert_exists)(
  rados_write_op_t write_op)
{
  tracepoint(librados, rados_write_op_assert_exists_enter, write_op);
  to_object_operation(write_op)->stat(nullptr, nullptr, nullptr);
  tracepoint(librados, rados_write_op_assert_exists_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_assert_exists);

// 添加区间比较，prval 用于接收该子操作的比较结果。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_cmpext)(
  rados_write_op_t write_op,
  const char *cmp_buf,
  size_t cmp_len,
  uint64_t off,
  int *prval)
{
  tracepoint(librados, rados_write_op_cmpext_enter, write_op, cmp_buf,
	     cmp_len, off, prval);
  // 传入起始偏移和比较字节数，实际比较要等复合写执行。
  to_object_operation(write_op)->cmpext(off, cmp_len, cmp_buf, prval);
  tracepoint(librados, rados_write_op_cmpext_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_cmpext);

// 将扩展属性比较作为后续写入的条件。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_cmpxattr)(
  rados_write_op_t write_op,
  const char *name,
  uint8_t comparison_operator,
  const char *value,
  size_t value_len)
{
  tracepoint(librados, rados_write_op_cmpxattr_enter, write_op, name, comparison_operator, value, value_len);
  bufferlist bl;
  // 按给定长度保留比较值，显式选择字符串比较模式。
  bl.append(value, value_len);
  to_object_operation(write_op)->cmpxattr(name,
					  comparison_operator,
					  CEPH_OSD_CMPXATTR_MODE_STRING,
					  bl);
  tracepoint(librados, rados_write_op_cmpxattr_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_cmpxattr);

// 为读写两类复合操作构造单键 OMAP 比较条件。
static void rados_c_omap_cmp(ObjectOperation *op,
			     const char *key,
			     uint8_t comparison_operator,
			     const char *val,
                             size_t key_len,
			     size_t val_len,
			     int *prval)
{
  bufferlist bl;
  // 值按显式长度复制，键长度由各版本入口提供。
  bl.append(val, val_len);
  std::map<std::string, pair<bufferlist, int> > assertions;
  // 带长度构造键名，允许新接口保留内嵌零字节。
  string lkey = string(key, key_len);

  // 将比较值和运算符绑定到同一个键，再登记子操作结果地址。
  assertions[lkey] = std::make_pair(bl, comparison_operator);
  op->omap_cmp(assertions, prval);
}

// 旧接口用 strlen 确定 OMAP 键长，值仍按显式长度读取。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_omap_cmp)(
  rados_write_op_t write_op,
  const char *key,
  uint8_t comparison_operator,
  const char *val,
  size_t val_len,
  int *prval)
{
  tracepoint(librados, rados_write_op_omap_cmp_enter, write_op, key, comparison_operator, val, val_len, prval);
  rados_c_omap_cmp(to_object_operation(write_op), key, comparison_operator,
                   val, strlen(key), val_len, prval);
  tracepoint(librados, rados_write_op_omap_cmp_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_omap_cmp);

// 新接口分别传入键和值的长度，支持二进制键。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_omap_cmp2)(
  rados_write_op_t write_op,
  const char *key,
  uint8_t comparison_operator,
  const char *val,
  size_t key_len,
  size_t val_len,
  int *prval)
{
  tracepoint(librados, rados_write_op_omap_cmp_enter, write_op, key, comparison_operator, val, val_len, prval);
  rados_c_omap_cmp(to_object_operation(write_op), key, comparison_operator,
                   val, key_len, val_len, prval);
  tracepoint(librados, rados_write_op_omap_cmp_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_omap_cmp2);

// 在复合写中加入设置扩展属性的操作。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_setxattr)(
  rados_write_op_t write_op,
  const char *name,
  const char *value,
  size_t value_len)
{
  tracepoint(librados, rados_write_op_setxattr_enter, write_op, name, value, value_len);
  bufferlist bl;
  // 复制完整属性值后将它与名称一同加入操作序列。
  bl.append(value, value_len);
  to_object_operation(write_op)->setxattr(name, bl);
  tracepoint(librados, rados_write_op_setxattr_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_setxattr);

// 将删除指定扩展属性的动作排在已有子操作之后。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_rmxattr)(
  rados_write_op_t write_op,
  const char *name)
{
  tracepoint(librados, rados_write_op_rmxattr_enter, write_op, name);
  to_object_operation(write_op)->rmxattr(name);
  tracepoint(librados, rados_write_op_rmxattr_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_rmxattr);

// 添加创建动作，非零 exclusive 要求对象此前不存在。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_create)(
  rados_write_op_t write_op,
  int exclusive,
  const char* category) // unused
{
  tracepoint(librados, rados_write_op_create_enter, write_op, exclusive);
  to_object_operation(write_op)->create(!!exclusive);
  tracepoint(librados, rados_write_op_create_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_create);

// 在复合写中加入从字节偏移 offset 开始的局部写入。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_write)(
  rados_write_op_t write_op,
  const char *buffer,
  size_t len,
  uint64_t offset)
{
  tracepoint(librados, rados_write_op_write_enter, write_op, buffer, len, offset);
  bufferlist bl;
  // 构造时复制输入数据，实际目标对象到提交时才指定。
  bl.append(buffer,len);
  to_object_operation(write_op)->write(offset, bl);
  tracepoint(librados, rados_write_op_write_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_write);

// 在操作序列中加入整对象替换，内容大小由 len 决定。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_write_full)(
  rados_write_op_t write_op,
  const char *buffer,
  size_t len)
{
  tracepoint(librados, rados_write_op_write_full_enter, write_op, buffer, len);
  bufferlist bl;
  // 只封装新内容，整对象覆盖无需起始偏移。
  bl.append(buffer,len);
  to_object_operation(write_op)->write_full(bl);
  tracepoint(librados, rados_write_op_write_full_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_write_full);

// 添加重复模式写入，按总字节数限定覆盖区间。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_writesame)(
  rados_write_op_t write_op,
  const char *buffer,
  size_t data_len,
  size_t write_len,
  uint64_t offset)
{
  tracepoint(librados, rados_write_op_writesame_enter, write_op, buffer, data_len, write_len, offset);
  bufferlist bl;
  // 缓冲链保存 data_len 字节的模式，写操作另携带 write_len。
  bl.append(buffer, data_len);
  to_object_operation(write_op)->writesame(offset, write_len, bl);
  tracepoint(librados, rados_write_op_writesame_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_writesame);

// 在复合操作执行到这里时将指定内容追加到对象末尾。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_append)(
  rados_write_op_t write_op,
  const char *buffer,
  size_t len)
{
  tracepoint(librados, rados_write_op_append_enter, write_op, buffer, len);
  bufferlist bl;
  // 构造时复制追加数据，客户端不提前查询对象大小。
  bl.append(buffer,len);
  to_object_operation(write_op)->append(bl);
  tracepoint(librados, rados_write_op_append_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_append);

// 向复合写添加删除对象的动作。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_remove)(
  rados_write_op_t write_op)
{
  tracepoint(librados, rados_write_op_remove_enter, write_op);
  to_object_operation(write_op)->remove();
  tracepoint(librados, rados_write_op_remove_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_remove);

// 把 offset 作为截断后的对象字节长度。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_truncate)(
  rados_write_op_t write_op,
  uint64_t offset)
{
  tracepoint(librados, rados_write_op_truncate_enter, write_op, offset);
  to_object_operation(write_op)->truncate(offset);
  tracepoint(librados, rados_write_op_truncate_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_truncate);

// 添加区间清零动作，起点和覆盖长度都按字节指定。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_zero)(
  rados_write_op_t write_op,
  uint64_t offset,
  uint64_t len)
{
  tracepoint(librados, rados_write_op_zero_enter, write_op, offset, len);
  to_object_operation(write_op)->zero(offset, len);
  tracepoint(librados, rados_write_op_zero_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_zero);

// 将对象类方法编入复合写，单独接收子操作结果码。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_exec)(
  rados_write_op_t write_op,
  const char *cls,
  const char *method,
  const char *in_buf,
  size_t in_len,
  int *prval)
{
  tracepoint(librados, rados_write_op_exec_enter, write_op, cls, method, in_buf, in_len, prval);
  bufferlist inbl;
  // 按长度复制方法入参，此入口省略返回数据缓冲区。
  inbl.append(in_buf, in_len);
  to_object_operation(write_op)->call(cls, method, inbl, NULL, NULL, prval);
  tracepoint(librados, rados_write_op_exec_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_exec);

// 从字符串键数组和带长度的值数组构造批量 OMAP 更新。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_omap_set)(
  rados_write_op_t write_op,
  char const* const* keys,
  char const* const* vals,
  const size_t *lens,
  size_t num)
{
  tracepoint(librados, rados_write_op_omap_set_enter, write_op, num);
  std::map<std::string, bufferlist> entries;
  // 每轮按同一下标配对键和值，重复键保留最后一份值。
  for (size_t i = 0; i < num; ++i) {
    tracepoint(librados, rados_write_op_omap_set_entry, keys[i], vals[i], lens[i]);
    bufferlist bl(lens[i]);
    bl.append(vals[i], lens[i]);
    entries[keys[i]] = bl;
  }
  // 将整理好的映射作为一个子操作加入复合写。
  to_object_operation(write_op)->omap_set(entries);
  tracepoint(librados, rados_write_op_omap_set_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_omap_set);

// 批量设置 OMAP 项，键和值都使用各自的字节长度。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_omap_set2)(
  rados_write_op_t write_op,
  char const* const* keys,
  char const* const* vals,
  const size_t *key_lens,
  const size_t *val_lens,
  size_t num)
{
  tracepoint(librados, rados_write_op_omap_set_enter, write_op, num);
  std::map<std::string, bufferlist> entries;
  // 每个输入位置分别读取键长和值长，允许键中包含零字节。
  for (size_t i = 0; i < num; ++i) {
    bufferlist bl(val_lens[i]);
    bl.append(vals[i], val_lens[i]);
    string key(keys[i], key_lens[i]);
    // 同名键在本地映射中合并，最后一次赋值生效。
    entries[key] = bl;
  }
  // 整批映射一次加入待提交序列。
  to_object_operation(write_op)->omap_set(entries);
  tracepoint(librados, rados_write_op_omap_set_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_omap_set2);

// 添加按字符串键集合删除 OMAP 项的操作。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_omap_rm_keys)(
  rados_write_op_t write_op,
  char const* const* keys,
  size_t keys_len)
{
  tracepoint(librados, rados_write_op_omap_rm_keys_enter, write_op, keys_len);
  for(size_t i = 0; i < keys_len; i++) {
    tracepoint(librados, rados_write_op_omap_rm_keys_entry, keys[i]);
  }
  // keys_len 表示键的个数，用集合去重后再登记删除动作。
  std::set<std::string> to_remove(keys, keys + keys_len);
  to_object_operation(write_op)->omap_rm_keys(to_remove);
  tracepoint(librados, rados_write_op_omap_rm_keys_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_omap_rm_keys);

// 用显式键长构造待删除的二进制键集合。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_omap_rm_keys2)(
  rados_write_op_t write_op,
  char const* const* keys,
  const size_t* key_lens,
  size_t keys_len)
{
  tracepoint(librados, rados_write_op_omap_rm_keys_enter, write_op, keys_len);
  std::set<std::string> to_remove;
  // 逐项按对应长度构造键，重复项只保留一次。
  for(size_t i = 0; i < keys_len; i++) {
    to_remove.emplace(keys[i], key_lens[i]);
  }
  // 提交的是集合删除子操作，构造阶段尚未改变对象。
  to_object_operation(write_op)->omap_rm_keys(to_remove);
  tracepoint(librados, rados_write_op_omap_rm_keys_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_omap_rm_keys2);

// 添加左闭右开的 OMAP 键区间删除操作。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_omap_rm_range2)(
  rados_write_op_t write_op,
  const char *key_begin,
  size_t key_begin_len,
  const char *key_end,
  size_t key_end_len)
{
  tracepoint(librados, rados_write_op_omap_rm_range_enter,
             write_op, key_begin, key_end);
  // 分别按两个端点的长度构造边界，末端键本身不删除。
  to_object_operation(write_op)->omap_rm_range({key_begin, key_begin_len},
                                               {key_end, key_end_len});
  tracepoint(librados, rados_write_op_omap_rm_range_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_omap_rm_range2);

// 将清除整个 OMAP 的操作加入当前复合写。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_omap_clear)(
  rados_write_op_t write_op)
{
  tracepoint(librados, rados_write_op_omap_clear_enter, write_op);
  to_object_operation(write_op)->omap_clear();
  tracepoint(librados, rados_write_op_omap_clear_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_omap_clear);

// 追加对象大小和预期写入大小提示，附加标志取零。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_set_alloc_hint)(
  rados_write_op_t write_op,
  uint64_t expected_object_size,
  uint64_t expected_write_size)
{
  tracepoint(librados, rados_write_op_set_alloc_hint_enter, write_op, expected_object_size, expected_write_size);
  to_object_operation(write_op)->set_alloc_hint(expected_object_size,
                                                expected_write_size, 0);
  tracepoint(librados, rados_write_op_set_alloc_hint_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_set_alloc_hint);

// 在复合写中携带分配提示及调用方指定的分配标志。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_write_op_set_alloc_hint2)(
  rados_write_op_t write_op,
  uint64_t expected_object_size,
  uint64_t expected_write_size,
  uint32_t flags)
{
  tracepoint(librados, rados_write_op_set_alloc_hint2_enter, write_op, expected_object_size, expected_write_size, flags);
  to_object_operation(write_op)->set_alloc_hint(expected_object_size,
                                                expected_write_size,
						flags);
  tracepoint(librados, rados_write_op_set_alloc_hint2_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_set_alloc_hint2);

// 将已构造的写子操作作为一笔单对象请求同步执行。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_write_op_operate)(
  rados_write_op_t write_op,
  rados_ioctx_t io,
  const char *oid,
  time_t *mtime,
  int flags)
{
  tracepoint(librados, rados_write_op_operate_enter, write_op, io, oid, mtime, flags);
  object_t obj(oid);
  auto oimpl = static_cast<librados::ObjectOperationImpl*>(write_op);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;

  // 提供秒级修改时间时先转换到操作容器内，避免保存调用方时间指针。
  if (mtime) {
    oimpl->rt = ceph::real_clock::from_time_t(*mtime);
    oimpl->prt = &oimpl->rt;
  }

  // 转换整笔请求的标志，等待上下文返回执行结果。
  int retval = ctx->operate(obj, &oimpl->o, oimpl->prt, translate_flags(flags));
  tracepoint(librados, rados_write_op_operate_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_operate);

// 同步提交支持 timespec 修改时间的复合写。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_write_op_operate2)(
  rados_write_op_t write_op,
  rados_ioctx_t io,
  const char *oid,
  struct timespec *ts,
  int flags)
{
  tracepoint(librados, rados_write_op_operate2_enter, write_op, io, oid, ts, flags);
  object_t obj(oid);
  auto oimpl = static_cast<librados::ObjectOperationImpl*>(write_op);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;

  // 显式提供时间时保留亚秒精度，转换后的值由操作容器保存。
  if (ts) {
    oimpl->rt = ceph::real_clock::from_timespec(*ts);
    oimpl->prt = &oimpl->rt;
  }

  // 把子操作和可选修改时间一并交给同步写路径。
  int retval = ctx->operate(obj, &oimpl->o, oimpl->prt, translate_flags(flags));
  tracepoint(librados, rados_write_op_operate_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_write_op_operate2);

// 异步提交复合写，所有子操作共用一个完成对象。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_write_op_operate)(
  rados_write_op_t write_op,
  rados_ioctx_t io,
  rados_completion_t completion,
  const char *oid,
  time_t *mtime,
  int flags)
{
  tracepoint(librados, rados_aio_write_op_operate_enter, write_op, io, completion, oid, mtime, flags);
  object_t obj(oid);
  auto oimpl = static_cast<librados::ObjectOperationImpl*>(write_op);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  librados::AioCompletionImpl *c = (librados::AioCompletionImpl*)completion;

  // 仅在提供修改时间时设置容器内的时间指针。
  if (mtime) {
    oimpl->rt = ceph::real_clock::from_time_t(*mtime);
    oimpl->prt = &oimpl->rt;
  }

  // 携带当前写快照上下文提交，历史快照视图会在登记写序号之前被拒绝。
  int retval = ctx->aio_operate(obj, &oimpl->o, c, ctx->snapc, oimpl->prt, translate_flags(flags));
  tracepoint(librados, rados_aio_write_op_operate_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_write_op_operate);

// 异步提交带高精度修改时间的单对象复合写。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_write_op_operate2)(
  rados_write_op_t write_op,
  rados_ioctx_t io,
  rados_completion_t completion,
  const char *oid,
  struct timespec *mtime,
  int flags)
{
  tracepoint(librados, rados_aio_write_op_operate2_enter, write_op, io, completion, oid, mtime, flags);
  object_t obj(oid);
  auto oimpl = static_cast<librados::ObjectOperationImpl*>(write_op);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  librados::AioCompletionImpl *c = (librados::AioCompletionImpl*)completion;

  // 将 timespec 转为内部时钟表示，无需异步借用原时间地址。
  if (mtime) {
    oimpl->rt = ceph::real_clock::from_timespec(*mtime);
    oimpl->prt = &oimpl->rt;
  }

  // 下层登记整笔写并提交给 Objecter，返回零后仍须检查完成结果。
  int retval = ctx->aio_operate(obj, &oimpl->o, c, ctx->snapc, oimpl->prt, translate_flags(flags));
  tracepoint(librados, rados_aio_write_op_operate_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_write_op_operate2);

// 创建空的复合读序列，分配失败时返回空句柄。
extern "C" rados_read_op_t LIBRADOS_C_API_DEFAULT_F(rados_create_read_op)()
{
  tracepoint(librados, rados_create_read_op_enter);
  // 读句柄直接指向操作序列，无需写操作的修改时间包装。
  rados_read_op_t retval = new (std::nothrow)::ObjectOperation;
  tracepoint(librados, rados_create_read_op_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_create_read_op);

// 销毁读操作序列，独立交付的结果迭代器由相应接口释放。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_release_read_op)(
  rados_read_op_t read_op)
{
  tracepoint(librados, rados_release_read_op_enter, read_op);
  delete (::ObjectOperation *)read_op;
  tracepoint(librados, rados_release_read_op_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_release_read_op);

// 设置最近一项读操作的标志，整笔请求的标志在提交时另传。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_read_op_set_flags)(
  rados_read_op_t read_op,
  int flags)
{
  tracepoint(librados, rados_read_op_set_flags_enter, read_op, flags);
  ((::ObjectOperation *)read_op)->set_last_op_flags(get_op_flags(flags));
  tracepoint(librados, rados_read_op_set_flags_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_read_op_set_flags);

// 添加版本检查，让后续读取受指定对象版本约束。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_read_op_assert_version)(
  rados_read_op_t read_op,
  uint64_t ver)
{
  tracepoint(librados, rados_read_op_assert_version_enter, read_op, ver);
  ((::ObjectOperation *)read_op)->assert_version(ver);
  tracepoint(librados, rados_read_op_assert_version_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_read_op_assert_version);

// 通过省略所有输出的状态查询断言对象存在。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_read_op_assert_exists)(
  rados_read_op_t read_op)
{
  tracepoint(librados, rados_read_op_assert_exists_enter, read_op);
  ((::ObjectOperation *)read_op)->stat(nullptr, nullptr, nullptr);
  tracepoint(librados, rados_read_op_assert_exists_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_read_op_assert_exists);

// 添加从字节偏移 off 开始的内容比较，结果写入子操作输出槽。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_read_op_cmpext)(
  rados_read_op_t read_op,
  const char *cmp_buf,
  size_t cmp_len,
  uint64_t off,
  int *prval)
{
  tracepoint(librados, rados_read_op_cmpext_enter, read_op, cmp_buf,
	     cmp_len, off, prval);
  ((::ObjectOperation *)read_op)->cmpext(off, cmp_len, cmp_buf, prval);
  tracepoint(librados, rados_read_op_cmpext_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_read_op_cmpext);

// 按字符串模式比较指定扩展属性。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_read_op_cmpxattr)(
  rados_read_op_t read_op,
  const char *name,
  uint8_t comparison_operator,
  const char *value,
  size_t value_len)
{
  tracepoint(librados, rados_read_op_cmpxattr_enter, read_op, name, comparison_operator, value, value_len);
  bufferlist bl;
  // 用显式字节长度保存比较值，比较运算符单独传递。
  bl.append(value, value_len);
  ((::ObjectOperation *)read_op)->cmpxattr(name,
					   comparison_operator,
					   CEPH_OSD_CMPXATTR_MODE_STRING,
					   bl);
  tracepoint(librados, rados_read_op_cmpxattr_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_read_op_cmpxattr);

// 使用以零结尾的键名添加 OMAP 比较条件。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_read_op_omap_cmp)(
  rados_read_op_t read_op,
  const char *key,
  uint8_t comparison_operator,
  const char *val,
  size_t val_len,
  int *prval)
{
  tracepoint(librados, rados_read_op_omap_cmp_enter, read_op, key, comparison_operator, val, val_len, prval);
  rados_c_omap_cmp((::ObjectOperation *)read_op, key, comparison_operator,
                   val,  strlen(key), val_len, prval);
  tracepoint(librados, rados_read_op_omap_cmp_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_read_op_omap_cmp);

// 键长由调用方指定，比较时可保留键内的零字节。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_read_op_omap_cmp2)(
  rados_read_op_t read_op,
  const char *key,
  uint8_t comparison_operator,
  const char *val,
  size_t key_len,
  size_t val_len,
  int *prval)
{
  tracepoint(librados, rados_read_op_omap_cmp_enter, read_op, key, comparison_operator, val, val_len, prval);
  rados_c_omap_cmp((::ObjectOperation *)read_op, key, comparison_operator,
                   val, key_len, val_len, prval);
  tracepoint(librados, rados_read_op_omap_cmp_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_read_op_omap_cmp2);

// 在复合读中请求对象大小、秒级修改时间和子操作状态。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_read_op_stat)(
  rados_read_op_t read_op,
  uint64_t *psize,
  time_t *pmtime,
  int *prval)
{
  tracepoint(librados, rados_read_op_stat_enter, read_op, psize, pmtime, prval);
  ((::ObjectOperation *)read_op)->stat(psize, pmtime, prval);
  tracepoint(librados, rados_read_op_stat_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_read_op_stat);

// 通过 timespec 输出带亚秒部分的修改时间。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_read_op_stat2)(
  rados_read_op_t read_op,
  uint64_t *psize,
  struct timespec *pmtime,
  int *prval)
{
  tracepoint(librados, rados_read_op_stat2_enter, read_op, psize, pmtime, prval);
  ((::ObjectOperation *)read_op)->stat(psize, pmtime, prval);
  tracepoint(librados, rados_read_op_stat2_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_read_op_stat2);

// 将子操作返回的缓冲链适配到调用方预先分配的连续空间。
class C_bl_to_buf : public Context {
  // 借用的输出地址，须保持有效直到子操作完成。
  char *out_buf;
  // 可写容量，以字节为单位。
  size_t out_len;
  // 可选的实际字节数输出地址，空间不足时写零。
  size_t *bytes_read;
  // 可选的子操作状态地址，也用于报告本地容量错误。
  int *prval;
public:
  // 接收底层结果的缓冲链，可能直接使用用户内存。
  bufferlist out_bl;
  // 保存调用方提供的输出位置和上限，等待结果返回后再填充。
  C_bl_to_buf(char *out_buf,
	      size_t out_len,
	      size_t *bytes_read,
	      int *prval) : out_buf(out_buf), out_len(out_len),
			    bytes_read(bytes_read), prval(prval) {}
  // 根据实际结果长度决定是否复制，不用方法返回码推断字节数。
  void finish(int r) override {
    // 结果过长时拒绝部分复制，避免产生看似完整的截断数据。
    if (out_bl.length() > out_len) {
      // 提供状态槽时以范围错误报告容量不足。
      if (prval)
	*prval = -ERANGE;
      // 提供计数槽时清零并提前结束，跳过后续复制。
      if (bytes_read)
	*bytes_read = 0;
      return;
    }
    // 成功容纳结果时按实际长度报告，允许短读。
    if (bytes_read)
      *bytes_read = out_bl.length();
    // 只有目标存在且底层没有直接填入用户地址时才补做复制。
    if (out_buf && !out_bl.is_provided_buffer(out_buf))
      out_bl.begin().copy(out_bl.length(), out_buf);
  }
};

// 向复合读加入区间读取，并分别接收字节数和状态码。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_read_op_read)(
  rados_read_op_t read_op,
  uint64_t offset,
  size_t len,
  char *buf,
  size_t *bytes_read,
  int *prval)
{
  tracepoint(librados, rados_read_op_read_enter, read_op, offset, len, buf, bytes_read, prval);
  // 为这项读取保存输出参数，回包时再执行长度检查。
  C_bl_to_buf *ctx = new C_bl_to_buf(buf, len, bytes_read, prval);
  // 先把用户内存挂到结果链上，允许下层直接写入。
  ctx->out_bl.push_back(buffer::create_static(len, buf));
  // 将结果链与收尾处理器一起登记在该读取子操作上。
  ((::ObjectOperation *)read_op)->read(offset, len, &ctx->out_bl, prval, ctx);
  tracepoint(librados, rados_read_op_read_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_read_op_read);

// 向复合读加入分块校验，校验结果缓冲区可省略。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_read_op_checksum)(
  rados_read_op_t read_op,
  rados_checksum_type_t type,
  const char *init_value,
  size_t init_value_len,
  uint64_t offset, size_t len,
  size_t chunk_size, char *pchecksum,
  size_t checksum_len, int *prval)
{
  tracepoint(librados, rados_read_op_checksum_enter, read_op, type, init_value,
	     init_value_len, offset, len, chunk_size);
  bufferlist init_value_bl;
  // 按指定长度封装算法初始值。
  init_value_bl.append(init_value, init_value_len);

  C_bl_to_buf *ctx = nullptr;
  // 仅在请求结果内容时创建带容量检查的复制处理器。
  if (pchecksum != nullptr) {
    ctx = new C_bl_to_buf(pchecksum, checksum_len, nullptr, prval);
  }
  // 转换算法标识并传递字节范围及块大小，省略输出时仍可接收状态。
  ((::ObjectOperation *)read_op)->checksum(get_checksum_op_type(type),
					   init_value_bl, offset, len,
					   chunk_size,
					   (ctx ? &ctx->out_bl : nullptr),
					   prval, ctx);
  tracepoint(librados, rados_read_op_checksum_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_read_op_checksum);

// 为无法预知返回长度的类方法按实际输出分配内存。
class C_out_buffer : public Context {
  // 接收库分配的结果指针，调用方随后用 rados_buffer_free 归还。
  char **out_buf;
  // 可选的返回字节数输出位置。
  size_t *out_len;
public:
  // 保存方法产生的原始数据，直到导出连续副本。
  bufferlist out_bl;
  // 记录两个输出槽，异步使用时它们都须存活到完成。
  C_out_buffer(char **out_buf, size_t *out_len) : out_buf(out_buf),
						  out_len(out_len) {}
  // 方法返回码的含义由类自行定义，这里只导出实际产生的数据。
  void finish(int r) override {
    // ignore r since we don't know the meaning of return values
    // from custom class methods
    do_out_buffer(out_bl, out_buf, out_len);
  }
};

// 添加类方法调用，输出内存由库在收到答复时分配。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_read_op_exec)(
  rados_read_op_t read_op,
  const char *cls,
  const char *method,
  const char *in_buf,
  size_t in_len,
  char **out_buf,
  size_t *out_len,
  int *prval)
{
  tracepoint(librados, rados_read_op_exec_enter, read_op, cls, method, in_buf, in_len, out_buf, out_len, prval);
  bufferlist inbl;
  // 输入数据在构造子操作时复制。
  inbl.append(in_buf, in_len);
  // 将输出槽保存在处理器中，方法状态则单独交给 prval。
  C_out_buffer *ctx = new C_out_buffer(out_buf, out_len);
  // 把接收链与导出处理器绑定到同一次调用。
  ((::ObjectOperation *)read_op)->call(cls, method, inbl, &ctx->out_bl, ctx,
				       prval);
  tracepoint(librados, rados_read_op_exec_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_read_op_exec);

// 使用调用方提供的固定容量缓冲区接收类方法结果。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_read_op_exec_user_buf)(
  rados_read_op_t read_op,
  const char *cls,
  const char *method,
  const char *in_buf,
  size_t in_len,
  char *out_buf,
  size_t out_len,
  size_t *used_len,
  int *prval)
{
  tracepoint(librados, rados_read_op_exec_user_buf_enter, read_op, cls, method, in_buf, in_len, out_buf, out_len, used_len, prval);
  // 保存容量和已用长度输出，结果过大时由处理器回报范围错误。
  C_bl_to_buf *ctx = new C_bl_to_buf(out_buf, out_len, used_len, prval);
  bufferlist inbl;
  // 按字节复制方法入参，再把返回数据接到固定容量处理器上。
  inbl.append(in_buf, in_len);
  ((::ObjectOperation *)read_op)->call(cls, method, inbl, &ctx->out_bl, ctx,
				       prval);
  tracepoint(librados, rados_read_op_exec_user_buf_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_read_op_exec_user_buf);

// 让 C 迭代句柄同时持有 OMAP 查询结果及遍历位置。
struct RadosOmapIter {
  // 按键排序保存本次查询的值，借出的键值地址依赖此映射。
  std::map<std::string, bufferlist> values;
  // 指向下一个待交付条目，完成处理器负责首次定位。
  std::map<std::string, bufferlist>::iterator i;
};

// 在 OMAP 结果填充后初始化游标。
class C_OmapIter : public Context {
  // 借用已交给调用方的迭代器，操作完成前不能释放。
  RadosOmapIter *iter;
public:
  // 绑定本次子操作对应的结果容器。
  explicit C_OmapIter(RadosOmapIter *iter) : iter(iter) {}
  // 回包后才取得起点，空映射的起点同时也是终点。
  void finish(int r) override {
    iter->i = iter->values.begin();
  }
};

// 在扩展属性集合解码后初始化遍历位置。
class C_XattrsIter : public Context {
  // 指向外部句柄持有的属性集合。
  librados::RadosXattrsIter *iter;
public:
  // 让完成处理器与读取子操作共用同一个迭代器。
  explicit C_XattrsIter(librados::RadosXattrsIter *iter) : iter(iter) {}
  // 在属性集合填充后定位首项，供 getxattrs_next 使用。
  void finish(int r) override {
    iter->i = iter->attrset.begin();
  }
};

// 添加全量扩展属性查询，先返回句柄，操作完成后才能遍历。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_read_op_getxattrs)(
  rados_read_op_t read_op,
  rados_xattrs_iter_t *iter,
  int *prval)
{
  tracepoint(librados, rados_read_op_getxattrs_enter, read_op, prval);
  // 为本次查询单独分配属性映射和游标。
  librados::RadosXattrsIter *xattrs_iter = new librados::RadosXattrsIter;
  // 子操作直接填入迭代器持有的集合，状态另写入 prval。
  ((::ObjectOperation *)read_op)->getxattrs(&xattrs_iter->attrset, prval);
  // 给刚加入的读取绑定游标初始化处理器。
  ((::ObjectOperation *)read_op)->set_handler(new C_XattrsIter(xattrs_iter));
  *iter = xattrs_iter;
  tracepoint(librados, rados_read_op_getxattrs_exit, *iter);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_read_op_getxattrs);

// 按起始键和前缀分页读取 OMAP 键值，此版本省略后续页标志。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_read_op_omap_get_vals)(
  rados_read_op_t read_op,
  const char *start_after,
  const char *filter_prefix,
  uint64_t max_return,
  rados_omap_iter_t *iter,
  int *prval)
{
  tracepoint(librados, rados_read_op_omap_get_vals_enter, read_op, start_after, filter_prefix, max_return, prval);
  RadosOmapIter *omap_iter = new RadosOmapIter;
  // 未指定起始键或前缀时使用空串。
  const char *start = start_after ? start_after : "";
  const char *filter = filter_prefix ? filter_prefix : "";
  // 从 start 之后按前缀筛选，最多返回 max_return 项。
  ((::ObjectOperation *)read_op)->omap_get_vals(
    start,
    filter,
    max_return,
    &omap_iter->values,
    nullptr,
    prval);
  // 先登记回包后的定位动作，再交付尚待填充的句柄。
  ((::ObjectOperation *)read_op)->set_handler(new C_OmapIter(omap_iter));
  *iter = omap_iter;
  tracepoint(librados, rados_read_op_omap_get_vals_exit, *iter);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_read_op_omap_get_vals);

// 分页查询 OMAP 键值，并允许单独获知是否还有后续结果。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_read_op_omap_get_vals2)(
  rados_read_op_t read_op,
  const char *start_after,
  const char *filter_prefix,
  uint64_t max_return,
  rados_omap_iter_t *iter,
  unsigned char *pmore,
  int *prval)
{
  tracepoint(librados, rados_read_op_omap_get_vals_enter, read_op, start_after, filter_prefix, max_return, prval);
  RadosOmapIter *omap_iter = new RadosOmapIter;
  // 空指针分别表示从默认位置开始和不限制前缀。
  const char *start = start_after ? start_after : "";
  const char *filter = filter_prefix ? filter_prefix : "";
  // 限制本页条数，结果写入迭代器，更多数据标志通过 pmore 返回。
  ((::ObjectOperation *)read_op)->omap_get_vals(
    start,
    filter,
    max_return,
    &omap_iter->values,
    (bool*)pmore,
    prval);
  // 用户拿到句柄时查询尚未执行，游标在完成处理器中定位。
  ((::ObjectOperation *)read_op)->set_handler(new C_OmapIter(omap_iter));
  *iter = omap_iter;
  tracepoint(librados, rados_read_op_omap_get_vals_exit, *iter);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_read_op_omap_get_vals2);

// 将只返回键的查询转换为通用键值迭代器。
struct C_OmapKeysIter : public Context {
  // 目标迭代器由调用方负责最终释放。
  RadosOmapIter *iter;
  // 临时接收按序排列的键集合，无需从对象读取值。
  std::set<std::string> keys;
  // 绑定外部迭代器以便在回包时转换表示。
  explicit C_OmapKeysIter(RadosOmapIter *iter) : iter(iter) {}
  // 查询结束后为每个键构造一个空值条目。
  void finish(int r) override {
    // map each key to an empty bl
    // 按集合遍历所有返回键，利用映射下标创建默认缓冲链。
    for (std::set<std::string>::const_iterator i = keys.begin();
	 i != keys.end(); ++i) {
      iter->values[*i];
    }
    // 全部键转入目标映射后再设置首项位置。
    iter->i = iter->values.begin();
  }
};

// 请求一页 OMAP 键名，沿用不报告后续页标志的接口。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_read_op_omap_get_keys)(
  rados_read_op_t read_op,
  const char *start_after,
  uint64_t max_return,
  rados_omap_iter_t *iter,
  int *prval)
{
  tracepoint(librados, rados_read_op_omap_get_keys_enter, read_op, start_after, max_return, prval);
  RadosOmapIter *omap_iter = new RadosOmapIter;
  // 临时键集合归处理器持有，外部迭代器留给调用方。
  C_OmapKeysIter *ctx = new C_OmapKeysIter(omap_iter);
  // 从指定键之后开始取数，空起点按空串传递。
  ((::ObjectOperation *)read_op)->omap_get_keys(
    start_after ? start_after : "",
    max_return, &ctx->keys, nullptr, prval);
  // 回包后由处理器将键集合转换成可遍历的条目。
  ((::ObjectOperation *)read_op)->set_handler(ctx);
  *iter = omap_iter;
  tracepoint(librados, rados_read_op_omap_get_keys_exit, *iter);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_read_op_omap_get_keys);

// 请求 OMAP 键名并通过 pmore 交付是否还有下一页。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_read_op_omap_get_keys2)(
  rados_read_op_t read_op,
  const char *start_after,
  uint64_t max_return,
  rados_omap_iter_t *iter,
  unsigned char *pmore,
  int *prval)
{
  tracepoint(librados, rados_read_op_omap_get_keys_enter, read_op, start_after, max_return, prval);
  RadosOmapIter *omap_iter = new RadosOmapIter;
  // 处理器持有本页键集合，完成时转换成通用迭代格式。
  C_OmapKeysIter *ctx = new C_OmapKeysIter(omap_iter);
  // 将分页起点、条数上限和后续页标志地址绑定到这次查询。
  ((::ObjectOperation *)read_op)->omap_get_keys(
    start_after ? start_after : "",
    max_return, &ctx->keys,
    (bool*)pmore, prval);
  // 先安装转换处理器，再将结果句柄交给调用方。
  ((::ObjectOperation *)read_op)->set_handler(ctx);
  *iter = omap_iter;
  tracepoint(librados, rados_read_op_omap_get_keys_exit, *iter);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_read_op_omap_get_keys2);

// 为两种键长约定共用按指定键集合取值的实现。
static void internal_rados_read_op_omap_get_vals_by_keys(rados_read_op_t read_op,
                                                         set<string>& to_get,
                                                         rados_omap_iter_t *iter,
                                                         int *prval)
{
  RadosOmapIter *omap_iter = new RadosOmapIter;
  // 将命中的键值直接写到独立迭代器持有的映射中。
  ((::ObjectOperation *)read_op)->omap_get_vals_by_keys(to_get,
                                                        &omap_iter->values,
                                                        prval);
  // 在结果解码之后定位游标，返回句柄时仍需等待复合读执行。
  ((::ObjectOperation *)read_op)->set_handler(new C_OmapIter(omap_iter));
  *iter = omap_iter;
}

// 由以零结尾的键名数组构造指定键查询。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_read_op_omap_get_vals_by_keys)(
  rados_read_op_t read_op,
  char const* const* keys,
  size_t keys_len,
  rados_omap_iter_t *iter,
  int *prval)
{
  tracepoint(librados, rados_read_op_omap_get_vals_by_keys_enter, read_op, keys, keys_len, iter, prval);
  // 按输入的键个数构造集合，合并重复键后统一登记查询。
  std::set<std::string> to_get(keys, keys + keys_len);
  internal_rados_read_op_omap_get_vals_by_keys(read_op, to_get, iter, prval);
  tracepoint(librados, rados_read_op_omap_get_vals_by_keys_exit, *iter);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_read_op_omap_get_vals_by_keys);

// 按每个键的显式字节长度构造指定键查询。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_read_op_omap_get_vals_by_keys2)(
  rados_read_op_t read_op,
  char const* const* keys,
  size_t num_keys,
  const size_t* key_lens,
  rados_omap_iter_t *iter,
  int *prval)
{
  tracepoint(librados, rados_read_op_omap_get_vals_by_keys_enter, read_op, keys, num_keys, iter, prval);
  std::set<std::string> to_get;
  // 每轮用同一下标的地址和长度生成键，保留内嵌零字节。
  for (size_t i = 0; i < num_keys; i++) {
    to_get.emplace(keys[i], key_lens[i]);
  }
  // 复用集合查询路径，结果按映射键序遍历。
  internal_rados_read_op_omap_get_vals_by_keys(read_op, to_get, iter, prval);
  tracepoint(librados, rados_read_op_omap_get_vals_by_keys_exit, *iter);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_read_op_omap_get_vals_by_keys2);

// 借出当前 OMAP 条目的键值及各自长度，然后向前移动一项。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_omap_get_next2)(
  rados_omap_iter_t iter,
  char **key,
  char **val,
  size_t *key_len,
  size_t *val_len)
{
  tracepoint(librados, rados_omap_get_next_enter, iter);
  RadosOmapIter *it = static_cast<RadosOmapIter *>(iter);
  // 到达末尾时将请求的指针置空、长度置零，返回码仍为成功。
  if (it->i == it->values.end()) {
    if (key)
      *key = NULL;
    if (val)
      *val = NULL;
    if (key_len)
      *key_len = 0;
    if (val_len)
      *val_len = 0;
    tracepoint(librados, rados_omap_get_next_exit, 0, key, val, val_len);
    return 0;
  }
  // 只填充调用方请求的字段，返回地址依赖迭代器持有的映射。
  if (key)
    *key = (char*)it->i->first.c_str();
  if (val)
    *val = it->i->second.c_str();
  // 键和值分别报告字节数，二进制键不能依靠 strlen 解析。
  if (key_len)
    *key_len = it->i->first.length();
  if (val_len)
    *val_len = it->i->second.length();
  // 即使省略部分输出，本次调用也会消费当前条目。
  ++it->i;
  tracepoint(librados, rados_omap_get_next_exit, 0, key, val, val_len);
  return 0;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_omap_get_next2);

// 旧接口省略键长输出，仍可获得值的字节数。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_omap_get_next)(
  rados_omap_iter_t iter,
  char **key,
  char **val,
  size_t *len)
{
  return LIBRADOS_C_API_DEFAULT_F(rados_omap_get_next2)(iter, key, val, nullptr, len);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_omap_get_next);

// 查询整个结果映射的条目数，推进游标不会减少该数值。
extern "C" unsigned int LIBRADOS_C_API_DEFAULT_F(rados_omap_iter_size)(
  rados_omap_iter_t iter)
{
  RadosOmapIter *it = static_cast<RadosOmapIter *>(iter);
  return it->values.size();
}
LIBRADOS_C_API_BASE_DEFAULT(rados_omap_iter_size);

// 释放 OMAP 结果集合，先前借出的键和值地址随之失效。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_omap_get_end)(
  rados_omap_iter_t iter)
{
  tracepoint(librados, rados_omap_get_end_enter, iter);
  RadosOmapIter *it = static_cast<RadosOmapIter *>(iter);
  delete it;
  tracepoint(librados, rados_omap_get_end_exit);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_omap_get_end);

// 同步执行单个对象上已经组装好的复合读。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_read_op_operate)(
  rados_read_op_t read_op,
  rados_ioctx_t io,
  const char *oid,
  int flags)
{
  tracepoint(librados, rados_read_op_operate_enter, read_op, io, oid, flags);
  object_t obj(oid);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  // 各子操作已有各自的输出位置，因此不再提供统一的结果缓冲链。
  int retval = ctx->operate_read(obj, (::ObjectOperation *)read_op, NULL,
				 translate_flags(flags));
  tracepoint(librados, rados_read_op_operate_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_read_op_operate);

// 异步提交单对象复合读，所有子操作输出地址都要保留到完成。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_aio_read_op_operate)(
  rados_read_op_t read_op,
  rados_ioctx_t io,
  rados_completion_t completion,
  const char *oid,
  int flags)
{
  tracepoint(librados, rados_aio_read_op_operate_enter, read_op, io, completion, oid, flags);
  object_t obj(oid);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  librados::AioCompletionImpl *c = (librados::AioCompletionImpl*)completion;
  // 下层按当前读快照准备请求，读操作不进入异步写等待链表。
  int retval = ctx->aio_operate_read(obj, (::ObjectOperation *)read_op,
				     c, translate_flags(flags), NULL);
  tracepoint(librados, rados_aio_read_op_operate_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_aio_read_op_operate);

// 请求将对象固定在缓存层。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_cache_pin)(
  rados_ioctx_t io,
  const char *o)
{
  tracepoint(librados, rados_cache_pin_enter, io, o);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  int retval = ctx->cache_pin(oid);
  tracepoint(librados, rados_cache_pin_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_cache_pin);

// 解除缓存固定，允许后续按缓存策略处理该对象。
extern "C" int LIBRADOS_C_API_DEFAULT_F(rados_cache_unpin)(
  rados_ioctx_t io,
  const char *o)
{
  tracepoint(librados, rados_cache_unpin_enter, io, o);
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  object_t oid(o);
  int retval = ctx->cache_unpin(oid);
  tracepoint(librados, rados_cache_unpin_exit, retval);
  return retval;
}
LIBRADOS_C_API_BASE_DEFAULT(rados_cache_unpin);

// 在对象枚举区间内计算第 n 个分片的边界，分片编号从零开始。
extern "C" void LIBRADOS_C_API_DEFAULT_F(rados_object_list_slice)(
  rados_ioctx_t io,
  const rados_object_list_cursor start,
  const rados_object_list_cursor finish,
  const size_t n,
  const size_t m,
  rados_object_list_cursor *split_start,
  rados_object_list_cursor *split_finish)
{
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;

  // 调用方须同时提供两端的输出槽位。
  ceph_assert(split_start);
  ceph_assert(split_finish);
  // 复用两个已分配的游标作为输出，空游标无法写入边界。
  hobject_t *split_start_hobj = (hobject_t*)(*split_start);
  hobject_t *split_finish_hobj = (hobject_t*)(*split_finish);
  ceph_assert(split_start_hobj);
  ceph_assert(split_finish_hobj);
  // 输入游标限定原始范围，首片和末片沿用相应的原始端点。
  hobject_t *start_hobj = (hobject_t*)(start);
  hobject_t *finish_hobj = (hobject_t*)(finish);

  // 下层按反转位序的哈希区间分成 m 份，要求 m 非零且 n 小于 m，条目数未必均等。
  ctx->object_list_slice(
      *start_hobj,
      *finish_hobj,
      n,
      m,
      split_start_hobj,
      split_finish_hobj);
}
LIBRADOS_C_API_BASE_DEFAULT(rados_object_list_slice);
