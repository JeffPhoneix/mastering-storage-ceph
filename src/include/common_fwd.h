#pragma once

// 同一批公共声明随构建选择 crimson 或 ceph 命名空间，引用方可共用下方的短名称。
#ifdef WITH_CRIMSON
#define TOPNSPC crimson
#else
#define TOPNSPC ceph
#endif

// 这里只声明类型，持有指针或引用的头文件无需引入完整实现。
namespace TOPNSPC::common {
  // 运行上下文汇集配置、计数器和按名称及类型查找的单例。
  class CephContext;
  // 每组计数器按事件编号记录数值或耗时。
  class PerfCounters;
  // 构建器在交付计数器组前定义各事件的类型。
  class PerfCountersBuilder;
  // 集合外层串行化对已注册计数器组的访问。
  class PerfCountersCollection;
  // 内层实现维护已注册的组，由外层保护其索引。
  class PerfCountersCollectionImpl;
  // 作用域结束时把从构造起经过的时间累加到指定事件。
  class PerfGuard;
  // 侵入式引用计数对象由最后释放引用的一方触发销毁。
  class RefCountedObject;
  // 派生接口禁用直接调用 get 和 put，限制手工增减引用。
  class RefCountedObjectSafe;
  // 等待者可独立持有完成条件，唤醒后取得完成结果。
  class RefCountedCond;
  // 等待式释放通过独立条件等待最后一份引用交还。
  class RefCountedWaitObject;
  // 配置代理为上下文提供配置读取和更新入口。
  class ConfigProxy;
}

// 认证层分别声明算法选择、具体密钥上下文和随机源。
namespace TOPNSPC::auth {
  // 管理当前支持的类型，并按类型提供共享的算法处理器。
  class CryptoManager;
  // 算法接口负责校验密钥材料并创建对应的处理上下文。
  class CryptoHandler;
  // 每份密钥的后端状态与可复用的算法处理器分开保存。
  class CryptoKeyHandler;
  // 密钥对象承载类型和密钥材料，供认证流程传递。
  class CryptoKey;
  // 随机源向调用方提供的缓冲区写入指定数量的随机字节。
  class CryptoRandom;
}

// 将选定命名空间中的类型引入当前作用域，不创建新的上下文或计数器。
using TOPNSPC::common::CephContext;
using TOPNSPC::common::PerfCounters;
using TOPNSPC::common::PerfCountersBuilder;
using TOPNSPC::common::PerfCountersCollection;
using TOPNSPC::common::PerfCountersCollectionImpl;
using TOPNSPC::common::PerfGuard;
using TOPNSPC::common::RefCountedObject;
using TOPNSPC::common::RefCountedObjectSafe;
using TOPNSPC::common::RefCountedCond;
using TOPNSPC::common::RefCountedWaitObject;
using TOPNSPC::common::ConfigProxy;
// 认证类型沿用相同的命名空间选择，前置声明和使用处指向同一类型。
using TOPNSPC::auth::CryptoManager;
using TOPNSPC::auth::CryptoHandler;
using TOPNSPC::auth::CryptoKeyHandler;
using TOPNSPC::auth::CryptoKey;
using TOPNSPC::auth::CryptoRandom;
