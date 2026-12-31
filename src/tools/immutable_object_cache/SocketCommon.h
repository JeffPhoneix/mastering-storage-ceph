// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CACHE_SOCKET_COMMON_H
#define CEPH_CACHE_SOCKET_COMMON_H

namespace ceph {
namespace immutable_obj_cache {

// 客户端在连接后发送注册信息。
static const int RBDSC_REGISTER        =  0X11;
// 查询指定快照对象的缓存位置。
static const int RBDSC_READ            =  0X12;
// 服务端确认注册，客户端据此开放查询。
static const int RBDSC_REGISTER_REPLY  =  0X13;
// 携带本地路径，空串可表示已确认对象不存在。
static const int RBDSC_READ_REPLY      =  0X14;
// 通知对象分派层继续向下读取。
static const int RBDSC_READ_RADOS      =  0X15;

// 读取阶段故障，工作会话可据此通知在途请求回源。
static const int ASIO_ERROR_READ = 0X01;
// 写入故障，已注册客户端对此类型执行断言。
static const int ASIO_ERROR_WRITE = 0X02;
// 连接尚未建立时的故障，独立于查询回退流程。
static const int ASIO_ERROR_CONNECT = 0X03;
// 预留的接入错误类别，当前监听器直接检查错误码。
static const int ASIO_ERROR_ACCEPT = 0X04;
// 显式标识消息不完整，客户端故障处理将其视为断言条件。
static const int ASIO_ERROR_MSG_INCOMPLETE = 0X05;

// 收发双方共用的协议消息基类。
class ObjectCacheRequest;
// 服务端每条连接对应的请求上下文。
class CacheSession;

// 原查询独占一次性回调，完成时传入回复消息指针。
typedef GenContextURef<ObjectCacheRequest*> CacheGenContextURef;

// 会话同步借出自身和请求，控制器经同一会话发送回复。
typedef std::function<void(CacheSession*, ObjectCacheRequest*)> ProcessMsg;

}  // namespace immutable_obj_cache
}  // namespace ceph
#endif  // CEPH_CACHE_SOCKET_COMMON_H
