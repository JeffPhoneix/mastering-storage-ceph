#ifndef BUFFER_FWD_H
#define BUFFER_FWD_H

namespace ceph {
  namespace buffer {
    // 片段和链表的前置声明须与实现使用同一内联版本命名空间。
    inline namespace v15_2_0 {
      // 单段视图只描述一块连续内存中的区间。
      class ptr;
      // 字节链可以把多个视图按顺序拼成一条消息。
      class list;
    }
    // 增量校验器定义在版本命名空间之外。
    class hash;
  }

  // 只声明参数或引用时，用这些别名即可避免引入完整的缓冲实现。
  using bufferptr = buffer::ptr;
  // 编解码接口借此传递可分段的字节序列。
  using bufferlist = buffer::list;
  // 调用方可跨多次更新保留同一校验状态。
  using bufferhash = buffer::hash;
}

#endif

