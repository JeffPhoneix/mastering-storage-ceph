// 此清单需要按不同的 OPTION 宏重复展开，不能用单次包含保护跳过第二次展开。
// y2c.py 只为标有 with_legacy 的选项输出宏调用，包含某组头文件并不代表整组都有旧字段。
// ConfigValues 按类型声明成员，md_config_t::legacy_values 再把配置名映射到成员指针。
#include "global_legacy_options.h"
#include "cephfs-mirror_legacy_options.h"
#include "mds_legacy_options.h"
// 客户端的 client_cache_size 由此清单提供，供 Client::trim_cache 读取目录项数量上限。
#include "mds-client_legacy_options.h"
// 管理器、监视器和 OSD 的旧字段共用同一名称索引，构造配置时会逐个核对定义是否存在。
#include "mgr_legacy_options.h"
#include "mon_legacy_options.h"
#include "osd_legacy_options.h"
// 当前块设备、镜像和不可变对象缓存这三组均未标记旧字段，仍由 build_options 收录完整定义。
#include "rbd_legacy_options.h"
#include "rbd-mirror_legacy_options.h"
#include "immutable-object-cache_legacy_options.h"
// 网关旧字段也由 update_legacy_vals 在配置初始化时写入生效值。
#include "rgw_legacy_options.h"
