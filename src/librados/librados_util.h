#include <cstdint>
#include "acconfig.h"
#include "include/rados/librados.h"
#include "IoCtxImpl.h"

#ifdef WITH_LTTNG
#include "tracing/librados.h"
#else
#define tracepoint(...)
#endif

// 返回校验子操作使用的单字节算法号，未知类型返回无符号值 255。
uint8_t get_checksum_op_type(rados_checksum_type_t type);
// 转换最近追加的单个子操作所用的标志，未识别的位不透传。
int get_op_flags(int flags);
// 为同步或异步提交转换整个复合请求的标志，供 IoCtxImpl 合并上下文选项。
int translate_flags(int flags);

// 把跨批次保持不变的访问参数和持续推进的枚举状态封装到同一列表句柄。
struct librados::ObjListCtx {
  // 内嵌副本保留打开列表时的池和定位信息，后续取批次从中读取命名空间。
  librados::IoCtxImpl dupctx;
  // 指向本对象的 dupctx，供 C 接口调用枚举和定位方法，无需单独释放。
  librados::IoCtxImpl *ctx;
  // 独占底层遍历位置、过滤条件和未消费完的对象列表。
  Objecter::NListContext *nlc;
  // 记录构造时指定的旧接口标志，当前 nobjects 打开路径使用默认的假值。
  bool legacy_list_api;

  // 借用调用方的 I/O 上下文来复制配置，接管传入的枚举状态。
  ObjListCtx(IoCtxImpl *c, Objecter::NListContext *nl, bool legacy=false)
    : nlc(nl),
      legacy_list_api(legacy) {
    // Get our own private IoCtxImpl so that namespace setting isn't
    // changed by caller between uses.
    ctx = &dupctx;
    // 复制定位器等设置并沿用原客户端和 Objecter，引用计数仍由副本自己维护。
    dupctx.dup(*c);
  }
  // 关闭列表时断开内部别名，内嵌的 I/O 上下文随句柄析构。
  ~ObjListCtx() {
    ctx = NULL;
    // 即使调用者未遍历到池尾，也要回收剩余批次和游标状态。
    delete nlc;
  }
};
