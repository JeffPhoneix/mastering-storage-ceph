#ifndef CEPH_RADOS_TYPES_H
#define CEPH_RADOS_TYPES_H

#include <stdint.h>

// Objecter 成功解码监听列表后，为每个监听登记追加一条记录。
/**
 * @struct obj_watch_t
 * One item from list_watchers
 */
struct obj_watch_t {
  /// Address of the Watcher
  // 传统格式的地址最多复制 255 字节，末字节强制置零。
  char addr[256];
  /// Watcher ID
  // 取监听方实体名中的数字编号，同一客户端可有多项登记。
  int64_t watcher_id;
  /// Cookie
  // 结合客户端编号区分同一对象上的不同监听。
  uint64_t cookie;
  /// Timeout in Seconds
  // 记录该监听的超时秒数，与单次通知等待应答的期限分开。
  uint32_t timeout_seconds;
}; 

// 按应答者分配记录，处理后用 rados_free_notify_response 统一释放。
struct notify_ack_t {
  // 尽管字段名含 notifier，此处来自应答监听方的全局客户端编号。
  uint64_t notifier_id;
  // 对应本次应答所属的监听登记。
  uint64_t cookie;
  // 非空载荷由解码器单独复制，空载荷保留空指针。
  char *payload;
  // 按字节读取二进制应答，末尾没有额外的字符串终止符。
  uint64_t payload_len;
};

// 超时时仍未应答的登记单列，不能用空载荷判断是否超时。
struct notify_timeout_t {
  // 来自未应答监听方的全局客户端编号。
  uint64_t notifier_id;
  // 用原监听标识匹配具体缺失的应答。
  uint64_t cookie;
};

// 枚举前用此特殊值选择所有命名空间，空字符串只选默认命名空间。
/**
 *
 * Pass as nspace argument to rados_ioctx_set_namespace()
 * before calling rados_nobjects_list_open() to return
 * all objects in all namespaces.
 */
#define	LIBRADOS_ALL_NSPACES "\001"

#endif
