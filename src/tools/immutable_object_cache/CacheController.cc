// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "CacheController.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_immutable_obj_cache
#undef dout_prefix
#define dout_prefix *_dout << "ceph::cache::CacheController: " << this << " " \
                           << __func__ << ": "

namespace ceph {
namespace immutable_obj_cache {

// 保留启动参数和配置上下文，推迟到初始化阶段创建存储。
CacheController::CacheController(CephContext *cct,
                                 const std::vector<const char*> &args):
  m_args(args), m_cct(cct) {
  ldout(m_cct, 20) << dendl;
}

// 先销毁持有控制器回调的服务端，再释放查询所用存储。
CacheController::~CacheController() {
  delete m_cache_server;
  delete m_object_cache_store;
}

// 准备好集群连接和本地目录后才允许主程序启动监听。
int CacheController::init() {
  ldout(m_cct, 20) << dendl;
  // 创建所有会话共用的缓存策略与限流器。
  m_object_cache_store = new ObjectCacheStore(m_cct);
  // TODO(dehao): make this configurable
  // 固定传入真值，启动时清除缓存根目录下的旧内容。
  int r = m_object_cache_store->init(true);
  // 初始化失败直接上报，跳过后续缓存初始化。
  if (r < 0) {
    lderr(m_cct) << "init error\n" << dendl;
    return r;
  }

  // 当前实现只返回成功，没有从磁盘恢复旧索引。
  r = m_object_cache_store->init_cache();
  if (r < 0) {
    lderr(m_cct) << "init error\n" << dendl;
  }

  return r;
}

// 从信号处理路径停止服务并关闭集群连接。
int CacheController::shutdown() {
  ldout(m_cct, 20) << dendl;

  int r;
  // 尚未进入监听阶段时没有服务端需要停止。
  if (m_cache_server != nullptr) {
    // 请求事件循环退出，失败时直接返回并跳过存储关闭。
    r = m_cache_server->stop();
    if (r < 0) {
      lderr(m_cct) << "stop error\n" << dendl;
      return r;
    }
  }

  // 此处要求存储已经创建，关闭错误原样传回。
  r = m_object_cache_store->shutdown();
  if (r < 0) {
    lderr(m_cct) << "stop error\n" << dendl;
    return r;
  }

  return r;
}

// 中断和终止信号共用相同的关停顺序。
void CacheController::handle_signal(int signum) {
  shutdown();
}

// 用客户端约定的本地路径创建监听器并驱动请求处理。
int CacheController::run() {
  try {
    // 从配置读取域套接字路径，与对象数据目录分开使用。
    std::string controller_path =
      m_cct->_conf.get_val<std::string>("immutable_object_cache_sock");
    // 空路径无法作为监听地址，直接报告参数无效。
    if (controller_path.empty()) {
      lderr(m_cct) << "'immutable_object_cache_sock' path not set" << dendl;
      return -EINVAL;
    }

    // 绑定前尝试删除旧路径，删除结果未在此检查。
    std::remove(controller_path.c_str());

    // 将本控制器的请求入口绑定给后续每个连接。
    m_cache_server = new CacheServer(m_cct, controller_path,
      std::bind(&CacheController::handle_request, this,
                std::placeholders::_1, std::placeholders::_2));

    // 事件循环退出后向主程序传回服务端错误。
    int ret = m_cache_server->run();
    if (ret != 0) {
      return ret;
    }

    return 0;
  // 将本层未处理的标准异常统一映射为故障返回码。
  } catch (std::exception& e) {
    lderr(m_cct) << "Exception: " << e.what() << dendl;
    return -EFAULT;
  }
}

// 根据解码后的具体消息类型构造同序号回复。
void CacheController::handle_request(CacheSession* session,
                                     ObjectCacheRequest* req) {
  ldout(m_cct, 20) << dendl;

  // 只有注册和查询属于服务端接受的请求。
  switch (req->get_request_type()) {
    case RBDSC_REGISTER: {
      // TODO(dehao): skip register and allow clients to lookup directly

      // 由注册消息取得客户端版本，保存到当前连接。
      auto req_reg_data = reinterpret_cast <ObjectCacheRegData*> (req);
      session->set_client_version(req_reg_data->version);

      // 注册确认仅回显序号，不携带数据路径。
      ObjectCacheRequest* reply = new ObjectCacheRegReplyData(
        RBDSC_REGISTER_REPLY, req->seq);
      // 会话接管回复，调用返回只表示已经发起发送。
      session->send(reply);
      break;
    }
    case RBDSC_READ: {
      // lookup object in local cache store
      // 每次从空路径开始，以便表达新客户端的对象缺失结果。
      std::string cache_path;
      ObjectCacheReadData* req_read_data =
        reinterpret_cast <ObjectCacheReadData*> (req);
      // 没有版本信息时沿用旧行为，为缺失对象也生成路径。
      bool return_dne_path = session->client_version().empty();
      // 只用对象身份查询，布局大小供限流，读区间由客户端处理。
      int ret = m_object_cache_store->lookup_object(
        req_read_data->pool_namespace, req_read_data->pool_id,
        req_read_data->snap_id, req_read_data->object_size,
        req_read_data->oid, return_dne_path, cache_path);
      ObjectCacheRequest* reply = nullptr;
      // 首次未命中或暂时跳过时立即指示回源，不等待后台填充。
      if (ret != OBJ_CACHE_PROMOTED && ret != OBJ_CACHE_DNE) {
        reply = new ObjectCacheReadRadosData(RBDSC_READ_RADOS, req->seq);
      } else {
        // 已缓存和已知不存在共用回复类型，路径是否为空还取决于客户端版本。
        reply = new ObjectCacheReadReplyData(RBDSC_READ_REPLY,
                                             req->seq, cache_path);
      }
      // 交给原会话编码，客户端用请求序号找回对应回调。
      session->send(reply);
      break;
    }
    // 收到回复类消息等非请求类型时触发断言。
    default:
      ldout(m_cct, 5) << "can't recongize request" << dendl;
      ceph_assert(0);
  }
}

}  // namespace immutable_obj_cache
}  // namespace ceph
