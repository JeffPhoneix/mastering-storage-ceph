// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/migration/NativeFormat.h"
#include "common/ceph_argparse.h"
#include "common/common_init.h"
#include "common/dout.h"
#include "common/errno.h"
#include "include/scope_guard.h"
#include "librbd/ImageCtx.h"
#include "json_spirit/json_spirit.h"
#include "boost/lexical_cast.hpp"
#include "librbd/Utils.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::NativeFormat: " << __func__ \
                           << ": "

namespace librbd {
namespace migration {

namespace {

// 类型标签决定是否走原生镜像打开流程。
const std::string TYPE_KEY{"type"};
// 显式监视器地址需要配套密钥。
const std::string MON_HOST_KEY{"mon_host"};
// 密钥字段也可引用目标集群的配置键。
const std::string SECRET_KEY{"key"};
// 集群名称用于选择默认路径下的配置文件。
const std::string CLUSTER_NAME_KEY{"cluster_name"};
// 客户端身份只用于新建的连接。
const std::string CLIENT_NAME_KEY{"client_name"};
// 数字池编号缺省为负一。
const std::string POOL_ID_KEY{"pool_id"};
// 非空池名与显式池编号互斥。
const std::string POOL_NAME_KEY{"pool_name"};
// 未指定命名空间时使用空串。
const std::string POOL_NAMESPACE_KEY{"pool_namespace"};
// 即使另有镜像编号也要求提供名称字段。
const std::string IMAGE_NAME_KEY{"image_name"};
// 旧格式镜像可能没有编号。
const std::string IMAGE_ID_KEY{"image_id"};
// 目标头部可按名称选择导入快照。
const std::string SNAP_NAME_KEY{"snap_name"};
// 数字快照编号也可用字符串编码。
const std::string SNAP_ID_KEY{"snap_id"};

} // anonymous namespace

// 将旧记录已有的位置字段序列化为原生来源描述。
template <typename I>
std::string NativeFormat<I>::build_source_spec(
    int64_t pool_id, const std::string& pool_namespace,
    const std::string& image_name, const std::string& image_id) {
  json_spirit::mObject source_spec;
  // 固定类型以便统一解析后仍走原生分支。
  source_spec[TYPE_KEY] = "native";
  source_spec[POOL_ID_KEY] = pool_id;
  source_spec[POOL_NAMESPACE_KEY] = pool_namespace;
  source_spec[IMAGE_NAME_KEY] = image_name;
  // 缺少编号时只保留名称，打开阶段据此识别旧格式。
  if (!image_id.empty()) {
    source_spec[IMAGE_ID_KEY] = image_id;
  }
  // 返回可交给来源解析器的 JSON 文本。
  return json_spirit::write(source_spec);
}

// 仅当类型存在且是精确匹配的字符串时认作原生来源。
template <typename I>
bool NativeFormat<I>::is_source_spec(
    const json_spirit::mObject& source_spec_object) {
  auto it = source_spec_object.find(TYPE_KEY);
  return it != source_spec_object.end() &&
         it->second.type() == json_spirit::str_type &&
         it->second.get_str() == "native";
}

// 校验来源、选择连接和只读视图，实际打开留给镜像状态机。
template <typename I>
int NativeFormat<I>::create_image_ctx(
    librados::IoCtx& dst_io_ctx,
    const json_spirit::mObject& source_spec_object,
    bool import_only, uint64_t src_snap_id, I** src_image_ctx,
    librados::Rados** src_rados) {
  auto cct = reinterpret_cast<CephContext*>(dst_io_ctx.cct());
  std::string cluster_name;
  std::string mon_host;
  std::string secret_key;
  std::string client_name;
  std::string pool_name;
  // 保留未指定池编号的哨兵，转换失败也由它标识。
  int64_t pool_id = -1;
  std::string pool_namespace;
  std::string image_name;
  std::string image_id;
  std::string snap_name;
  // 尚未选择数字快照时允许按名称打开或使用头部。
  uint64_t snap_id = CEPH_NOSNAP;
  int r;

  // 可选监视器地址只接受字符串，类型错误立即拒绝。
  if (auto it = source_spec_object.find(MON_HOST_KEY);
      it != source_spec_object.end()) {
    if (it->second.type() == json_spirit::str_type) {
      mon_host = it->second.get_str();
    } else {
      lderr(cct) << "invalid mon host" << dendl;
      return -EINVAL;
    }
  }

  // 密钥先按字符串保存，建立连接时才解析配置引用。
  if (auto it = source_spec_object.find(SECRET_KEY);
      it != source_spec_object.end()) {
    if (it->second.type() == json_spirit::str_type) {
      secret_key = it->second.get_str();
    } else {
      lderr(cct) << "invalid key" << dendl;
      return -EINVAL;
    }
  }

  // 显式地址缺少凭据时不能建立独立连接。
  if (!mon_host.empty() && secret_key.empty()) {
    lderr(cct) << "cannot specify mon host without key" << dendl;
    return -EINVAL;
  // 单独给出密钥也不能用它改写目标池的现有连接。
  } else if (mon_host.empty() && !secret_key.empty()) {
    lderr(cct) << "cannot specify key without mon host" << dendl;
    return -EINVAL;
  }

  // 集群名必须是字符串，用来定位独立配置。
  if (auto it = source_spec_object.find(CLUSTER_NAME_KEY);
      it != source_spec_object.end()) {
    if (it->second.type() == json_spirit::str_type) {
      cluster_name = it->second.get_str();
    } else {
      lderr(cct) << "invalid cluster name" << dendl;
      return -EINVAL;
    }
    // 一旦给出集群名字段就拒绝同时提供非空监视器地址。
    if (!mon_host.empty()) {
      lderr(cct) << "cannot specify both cluster name and mon host" << dendl;
      return -EINVAL;
    }
  }

  // 客户端名只适用于明确指定的源集群。
  if (auto it = source_spec_object.find(CLIENT_NAME_KEY);
      it != source_spec_object.end()) {
    // 复用本地连接时无法另选身份。
    if (cluster_name.empty() && mon_host.empty()) {
      lderr(cct) << "cannot specify client name without cluster name or mon host"
                 << dendl;
      return -EINVAL;
    }
    // 此处只检查字符串类型，实体名语法在初始化前验证。
    if (it->second.type() == json_spirit::str_type) {
      client_name = it->second.get_str();
    } else {
      lderr(cct) << "invalid client name" << dendl;
      return -EINVAL;
    }
  }

  // 先取可选池名，后面的编号校验依赖它是否为空。
  if (auto it = source_spec_object.find(POOL_NAME_KEY);
      it != source_spec_object.end()) {
    if (it->second.type() == json_spirit::str_type) {
      pool_name = it->second.get_str();
    } else {
      lderr(cct) << "invalid pool name" << dendl;
      return -EINVAL;
    }
  }

  // 若提供池编号，先排除非空池名造成的双重定位。
  if (auto it = source_spec_object.find(POOL_ID_KEY);
      it != source_spec_object.end()) {
    if (!pool_name.empty()) {
      lderr(cct) << "cannot specify both pool name and pool id" << dendl;
      return -EINVAL;
    }
    // 数值直接按有符号编号读取，字符串则尝试转换。
    if (it->second.type() == json_spirit::int_type) {
      pool_id = it->second.get_int64();
    } else if (it->second.type() == json_spirit::str_type) {
      try {
        pool_id = boost::lexical_cast<int64_t>(it->second.get_str());
      // 转换异常保留负一，与不支持的字段类型一起判错。
      } catch (boost::bad_lexical_cast&) {
      }
    }
    // 显式负一与解析失败均不能用于创建池上下文。
    if (pool_id == -1) {
      lderr(cct) << "invalid pool id" << dendl;
      return -EINVAL;
    }
  }

  // 两种定位方式至少有一种可用才能继续。
  if (pool_name.empty() && pool_id == -1) {
    lderr(cct) << "missing pool name or pool id" << dendl;
    return -EINVAL;
  }

  // 可选命名空间必须是字符串，随后应用到源池。
  if (auto it = source_spec_object.find(POOL_NAMESPACE_KEY);
      it != source_spec_object.end()) {
    if (it->second.type() == json_spirit::str_type) {
      pool_namespace = it->second.get_str();
    } else {
      lderr(cct) << "invalid pool namespace" << dendl;
      return -EINVAL;
    }
  }

  // 镜像名称字段必须存在且为字符串，此处未检查长度。
  if (auto it = source_spec_object.find(IMAGE_NAME_KEY);
      it != source_spec_object.end()) {
    if (it->second.type() == json_spirit::str_type) {
      image_name = it->second.get_str();
    } else {
      lderr(cct) << "invalid image name" << dendl;
      return -EINVAL;
    }
  } else {
    lderr(cct) << "missing image name" << dendl;
    return -EINVAL;
  }

  // 可选镜像编号按字符串传给原生镜像构造函数。
  if (auto it = source_spec_object.find(IMAGE_ID_KEY);
      it != source_spec_object.end()) {
    if (it->second.type() == json_spirit::str_type) {
      image_id = it->second.get_str();
    } else {
      lderr(cct) << "invalid image id" << dendl;
      return -EINVAL;
    }
  }

  // 可选快照名先保存，后面按是否非空判断与编号的冲突。
  if (auto it = source_spec_object.find(SNAP_NAME_KEY);
      it != source_spec_object.end()) {
    if (it->second.type() == json_spirit::str_type) {
      snap_name = it->second.get_str();
    } else {
      lderr(cct) << "invalid snap name" << dendl;
      return -EINVAL;
    }
  }

  // 显式快照编号不能与非空快照名并用。
  if (auto it = source_spec_object.find(SNAP_ID_KEY);
      it != source_spec_object.end()) {
    if (!snap_name.empty()) {
      lderr(cct) << "cannot specify both snap name and snap id" << dendl;
      return -EINVAL;
    }
    // 整数直接读取，字符串按无符号快照编号转换。
    if (it->second.type() == json_spirit::int_type) {
      snap_id = it->second.get_uint64();
    } else if (it->second.type() == json_spirit::str_type) {
      try {
        snap_id = boost::lexical_cast<uint64_t>(it->second.get_str());
      // 转换失败仍保留头部哨兵，交给下面统一拒绝。
      } catch (boost::bad_lexical_cast&) {
      }
    }
    // 显式指定的快照编号不能是头部哨兵。
    if (snap_id == CEPH_NOSNAP) {
      lderr(cct) << "invalid snap id" << dendl;
      return -EINVAL;
    }
  }

  // snapshot is required for import to keep source read-only
  // 先检查导入描述自身是否固定了快照，调用方传来的视图不能替代这项要求。
  if (import_only && snap_name.empty() && snap_id == CEPH_NOSNAP) {
    lderr(cct) << "snap name or snap id required for import" << dendl;
    return -EINVAL;
  }

  // import snapshot is used only for destination image HEAD
  // otherwise, src_snap_id corresponds to destination image "opened at"
  // snap_id
  // 目标打开在快照上时优先使用映射后的源编号，覆盖描述中的选择。
  if (src_snap_id != CEPH_NOSNAP) {
    snap_id = src_snap_id;
  }

  // 连接暂由局部智能指针持有，后续任一步失败都会释放它。
  std::unique_ptr<librados::Rados> rados_ptr;
  // 集群名或监视器地址非空才需要独立的客户端上下文。
  if (!cluster_name.empty() || !mon_host.empty()) {
    // manually bootstrap a CephContext, skipping reading environment
    // variables for now -- since we don't have access to command line
    // arguments here, the least confusing option is to limit initial
    // remote cluster config to a file in the default location
    // TODO: support merging in effective local cluster config to get
    // overrides for log levels, etc
    // 按客户端实体初始化，未指定名称时保留默认身份。
    CephInitParameters iparams(CEPH_ENTITY_TYPE_CLIENT);
    // 显式身份解析失败则在创建上下文前返回参数错误。
    if (!client_name.empty() && !iparams.name.from_str(client_name)) {
      lderr(cct) << "failed to set remote client name" << dendl;
      return -EINVAL;
    }

    // 为源集群单独创建配置环境。
    auto remote_cct = common_preinit(iparams, CODE_ENVIRONMENT_LIBRARY, 0);
    // 作用域结束时归还初始引用，包括配置或连接失败的早退路径。
    auto put_remote_cct = make_scope_guard([remote_cct] { remote_cct->put(); });

    // 按集群名查配置时先设置参与路径展开的集群字段。
    if (!cluster_name.empty()) {
      remote_cct->_conf->cluster = cluster_name;

      // pass CEPH_CONF_FILE_DEFAULT instead of nullptr to prevent
      // CEPH_CONF environment variable from being picked up
      // 指定默认配置路径，避免从环境变量选到另一套文件。
      r = remote_cct->_conf.parse_config_files(CEPH_CONF_FILE_DEFAULT, nullptr,
                                               0);
      // 读取失败直接返回，不降级到目标集群。
      if (r < 0) {
        remote_cct->_conf.complain_about_parse_error(cct);
        lderr(cct) << "failed to read ceph conf for remote cluster: "
                   << cpp_strerror(r) << dendl;
        return r;
      }
    // 显式地址模式直接为新上下文设置连接参数。
    } else if (!mon_host.empty()) {
      ldout(cct, 5) << "found mon host in source spec: " << mon_host << dendl;
      // 配置键引用需先通过已连接的目标集群解析。
      if (util::is_config_key_uri(secret_key)) {
        ldout(cct, 5) << "found key ref in source spec: " << secret_key << dendl;
        librados::Rados dest_rados(dst_io_ctx);
        // 用取回的值替换引用，失败时不尝试连接源端。
        r = util::get_config_key(dest_rados, secret_key, &secret_key);
        if (r < 0) {
          lderr(cct) << "failed to retrieve secret key: " << cpp_strerror(r)
                     << dendl;
          return r;
        }
      }

      // 先写入监视器地址，配置拒绝该值就返回原错误。
      r = remote_cct->_conf.set_val(MON_HOST_KEY, mon_host);
      if (r < 0) {
        lderr(cct) << "failed to set_val " << MON_HOST_KEY << ": "
                   << cpp_strerror(r) << dendl;
        return r;
      }
      // 在同一上下文写入凭据，失败时不发布客户端。
      r = remote_cct->_conf.set_val(SECRET_KEY, secret_key);
      if (r < 0) {
        lderr(cct) << "failed to set_val " << SECRET_KEY << ": "
                   << cpp_strerror(r) << dendl;
        return r;
      }
    }

    // 应用已选配置后再初始化源客户端。
    remote_cct->_conf.apply_changes(nullptr);

    // 新客户端由局部指针托管，初始化成功是后续连接的前提。
    rados_ptr.reset(new librados::Rados());
    r = rados_ptr->init_with_context(remote_cct);
    ceph_assert(r == 0);

    ldout(cct, 5) << "going to connect to remote cluster" <<dendl;
    // 同步连接失败时返回原错误，尚未交出连接所有权。
    r = rados_ptr->connect();
    if (r < 0) {
      lderr(cct) << "failed to connect to remote cluster: " << cpp_strerror(r)
                 << dendl;
      return r;
    }
  } else {
    // 没有独立集群参数时从目标池复用已有连接。
    rados_ptr.reset(new librados::Rados(dst_io_ctx));
  }

  librados::IoCtx src_io_ctx;
  // 非空名称走按名开池，否则使用已校验的数字编号。
  if (!pool_name.empty()) {
    r = rados_ptr->ioctx_create(pool_name.c_str(), src_io_ctx);
  } else {
    r = rados_ptr->ioctx_create2(pool_id, src_io_ctx);
  }
  // 开池失败时局部连接随返回释放。
  if (r < 0) {
    lderr(cct) << "failed to open source image pool: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  // 在构造镜像前切换到源命名空间，避免同名镜像定位错误。
  src_io_ctx.set_namespace(pool_namespace);

  // 仅在没有有效数字编号时才使用快照名，两个构造分支都以只读方式创建。
  if (!snap_name.empty() && snap_id == CEPH_NOSNAP) {
    *src_image_ctx = I::create(image_name, image_id, snap_name.c_str(),
                               src_io_ctx, true);
  } else {
    // 数字分支也接受旧迁移的头部哨兵。
    *src_image_ctx = I::create(image_name, image_id, snap_id, src_io_ctx,
                               true);
  }

  // 独立客户端需要活到源镜像关闭，成功后才交出所有权。
  if (!cluster_name.empty() || !mon_host.empty()) {
    *src_rados = rados_ptr.release();
  } else {
    // 复用连接时调用方无需额外删除客户端。
    *src_rados = nullptr;
  }

  return 0;
}

} // namespace migration
} // namespace librbd

template class librbd::migration::NativeFormat<librbd::ImageCtx>;
