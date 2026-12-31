#pragma once

#include "msg/Message.h"

/*
 * MMDSOp is used to ensure that all incoming MDS-MDS
 * messages in MDSRankDispatcher are versioned. Therefore
 * all MDS-MDS messages must be of type MMDSOp.
 */
// MDSRankDispatcher 对来自其他 MDS 的消息断言此类型，让派生操作统一走带版本的消息接口。
class MMDSOp : public SafeMessage {
public:
  // 将操作码和可选的版本参数原样转交 SafeMessage，基类不另加负载字段。
  template<typename... Types>
  MMDSOp(Types&&... args)
    : SafeMessage(std::forward<Types>(args)...) {}
};
