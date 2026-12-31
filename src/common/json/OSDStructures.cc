#include "OSDStructures.h"

#include "common/ceph_json.h"
#include "common/io_exerciser/OpType.h"

using namespace ceph::messaging::osd;

// 把对象定位条件写进调用方已打开的命令对象。
void OSDMapRequest::dump(Formatter* f) const {
  // 选择对象映射查询，监视器会先查池再计算放置组。
  encode_json("prefix", "osd map", f);
  // 按池名发起查询，数值池编号由监视器解析。
  encode_json("pool", pool, f);
  // 请求键使用 object，回包中的对象名另用 objname。
  encode_json("object", object, f);
  // 命名空间单独传送，空串也会写入请求。
  encode_json("nspace", nspace, f);
  // 指定回包格式，便于调用方选择对应的解析方式。
  encode_json("format", format, f);
}

// 从命令对象还原查询条件，不执行映射计算。
void OSDMapRequest::decode_json(JSONObj* obj) {
  // 读取池名以限定后续对象查找范围。
  JSONDecoder::decode_json("pool", pool, obj);
  // 取出原始对象名，无需从带命名空间的展示名拆分。
  JSONDecoder::decode_json("object", object, obj);
  // 缺失的命名空间解为空串，对应默认命名空间。
  JSONDecoder::decode_json("nspace", nspace, obj);
  // 普通字符串缺键会清空，不能依赖成员初值继续保留 json。
  JSONDecoder::decode_json("format", format, obj);
}

// 将已有的放置快照写入格式化器，原样保留两组 OSD 的顺序。
void OSDMapReply::dump(Formatter* f) const {
  // 先标明这次映射计算所依据的版本。
  encode_json("epoch", epoch, f);
  // 同时保留查询用的池名和该版本中解析出的池编号。
  encode_json("pool", pool, f);
  encode_json("pool_id", pool_id, f);
  // 输出监视器拼好的对象全名，不再追加命名空间。
  encode_json("objname", objname, f);
  // 保留归并前的哈希定位结果，便于和实际放置组对应。
  encode_json("raw_pgid", raw_pgid, f);
  // 写出按池的放置组数归并后的标识。
  encode_json("pgid", pgid, f);
  // 目标列表按槽位输出，主节点编号独立于数组位置。
  encode_json("up", up, f);
  encode_json("up_primary", up_primary, f);
  // 实际服务列表可能偏离目标列表，不能用上面的结果代填。
  encode_json("acting", acting, f);
  // 显式写出当前主节点，避免接收方从数组首项推断。
  encode_json("acting_primary", acting_primary, f);
}

// 把回包逐项复制到本地成员，转换出错时先前已写入的字段仍保留。
void OSDMapReply::decode_json(JSONObj* obj) {
  // 读取版本号供调用方判断快照来源，缺键会得到零。
  JSONDecoder::decode_json("epoch", epoch, obj);
  // 将池名和数值编号一起保留，避免再次按名称查询。
  JSONDecoder::decode_json("pool", pool, obj);
  JSONDecoder::decode_json("pool_id", pool_id, obj);
  // 读取完整对象名，其中可能已经包含命名空间。
  JSONDecoder::decode_json("objname", objname, obj);
  // 两个放置组标识按文本保存，无需在客户端重复散列。
  JSONDecoder::decode_json("raw_pgid", raw_pgid, obj);
  JSONDecoder::decode_json("pgid", pgid, obj);
  // 序列解码先清空旧列表，再按回包顺序追加目标节点编号。
  JSONDecoder::decode_json("up", up, obj);
  // 独立读取目标主节点，不能视为数组下标。
  JSONDecoder::decode_json("up_primary", up_primary, obj);
  // 保留实际服务槽位顺序，按分片号访问前仍须检查数组边界。
  JSONDecoder::decode_json("acting", acting, obj);
  // 缺键会得到零，而零也是合法的 OSD 编号，非负检查无法识别缺键。
  JSONDecoder::decode_json("acting_primary", acting_primary, obj);
}

// 构造按池读取属性的命令。
void OSDPoolGetRequest::dump(Formatter* f) const {
  // 以查询前缀选择只读分支。
  encode_json("prefix", "osd pool get", f);
  // 限定返回属性所属的池。
  encode_json("pool", pool, f);
  // 将单项名称或 all 交给监视器筛选适用属性。
  encode_json("var", var, f);
  // 指定属性应以何种格式返回。
  encode_json("format", format, f);
}

// 还原属性查询，不在本地枚举池支持的属性。
void OSDPoolGetRequest::decode_json(JSONObj* obj) {
  // 从请求中获取池名和属性选择条件。
  JSONDecoder::decode_json("pool", pool, obj);
  JSONDecoder::decode_json("var", var, obj);
  // 读取期望的输出格式，缺键时不会沿用初始化值。
  JSONDecoder::decode_json("format", format, obj);
}

// 仅重编码有值的属性，未查询的项目不会变成显式的零或假。
void OSDPoolGetReply::dump(Formatter* f) const {
  // 分别输出目标副本或分片总数及允许提供服务的最低数量。
  encode_json("size", size, f);
  encode_json("min_size", min_size, f);
  // 放置组总数与放置计算使用的数量可能不同，需分别传递。
  encode_json("pg_num", pg_num, f);
  encode_json("pgp_num", pgp_num, f);
  // 规则编号作为后备值时也按字符串输出。
  encode_json("crush_rule", crush_rule, f);
  // 独立传递覆盖写权限，避免与纠删码优化开关混淆。
  encode_json("allow_ec_overwrites", allow_ec_overwrites, f);
  // 分开编码删除、调整放置组数和调整副本数三项限制。
  encode_json("nodelete", nodelete, f);
  encode_json("nopgchange", nopgchange, f);
  encode_json("nosizechange", nosizechange, f);
  // 分别传递常规巡检和深度巡检的禁用标志。
  encode_json("noscrub", noscrub, f);
  // 深度巡检键按监视器约定保留连字符。
  encode_json("nodeep-scrub", nodeep_scrub, f);
  // 只携带纠删码配置名，详细参数需另行查询。
  encode_json("erasure_code_profile", erasure_code_profile, f);
  // 快速读取沿用监视器的整数表示。
  encode_json("fast_read", fast_read, f);
  // 已明确关闭优化时仍需写出假值。
  encode_json("allow_ec_optimizations", allow_ec_optimizations, f);
}

// 按回包实际提供的属性更新成员，缺键重置对应的可选值。
void OSDPoolGetReply::decode_json(JSONObj* obj) {
  // 分别读取总数和最低可用数，不由其中一项推算另一项。
  JSONDecoder::decode_json("size", size, obj);
  JSONDecoder::decode_json("min_size", min_size, obj);
  // 区分当前放置组数与参与放置计算的数量。
  JSONDecoder::decode_json("pg_num", pg_num, obj);
  JSONDecoder::decode_json("pgp_num", pgp_num, obj);
  // 按文本接收规则名或监视器返回的编号字符串。
  JSONDecoder::decode_json("crush_rule", crush_rule, obj);
  // 只有回包提供覆盖写标志时才能区分允许和禁止。
  JSONDecoder::decode_json("allow_ec_overwrites", allow_ec_overwrites, obj);
  // 逐项恢复修改限制，单项查询不会沿用上次的其他限制。
  JSONDecoder::decode_json("nodelete", nodelete, obj);
  JSONDecoder::decode_json("nopgchange", nopgchange, obj);
  JSONDecoder::decode_json("nosizechange", nosizechange, obj);
  // 普通巡检与深度巡检各自读取，允许只返回其中一项。
  JSONDecoder::decode_json("noscrub", noscrub, obj);
  // 按带连字符的协议键查找，避免把已返回的标志误作缺失。
  JSONDecoder::decode_json("nodeep-scrub", nodeep_scrub, obj);
  // 保留配置名缺失状态，后续按名称查配置前应先检查。
  JSONDecoder::decode_json("erasure_code_profile", erasure_code_profile, obj);
  // 整数转换失败会清空该可选值并抛出带字段名的解码错误。
  JSONDecoder::decode_json("fast_read", fast_read, obj);
  // 此处保留缺键状态，是否按未启用处理由消费者决定。
  JSONDecoder::decode_json("allow_ec_optimizations", allow_ec_optimizations, obj);
}

// 把一次池属性设置编码为命令，参数合法性由监视器判断。
void OSDPoolSetRequest::dump(Formatter* f) const {
  // 选择修改分支，与同样携带池名和属性名的查询区分。
  encode_json("prefix", "osd pool set", f);
  // 用池名和属性名共同定位待修改项。
  encode_json("pool", pool, f);
  encode_json("var", var, f);
  // 按文本传递新值，未赋值会省略命令声明要求的 val 键。
  encode_json("val", val, f);
  // 确认选项只有显式指定时才会随请求发送。
  encode_json("yes_i_really_mean_it", yes_i_really_mean_it, f);
}

// 恢复设置参数，解码完成不代表监视器已接受变更。
void OSDPoolSetRequest::decode_json(JSONObj* obj) {
  // 先提取目标池和待修改的属性。
  JSONDecoder::decode_json("pool", pool, obj);
  JSONDecoder::decode_json("var", var, obj);
  // 区分未提供新值与明确传入空字符串。
  JSONDecoder::decode_json("val", val, obj);
  // 缺少确认键时清除旧选择，避免复用上次请求的授权。
  JSONDecoder::decode_json("yes_i_really_mean_it", yes_i_really_mean_it, obj);
}

// 构造独立于池查询的纠删码配置查询。
void OSDECProfileGetRequest::dump(Formatter* f) const {
  // 按前缀让监视器查找已保存的配置表。
  encode_json("prefix", "osd erasure-code-profile get", f);
  // 按配置名索引，未知名称由监视器返回不存在错误。
  encode_json("name", name, f);
  // 选择 JSON 对象或逐行键值文本，二者的解析路径不同。
  encode_json("format", format, f);
}

// 读取配置查询的名称和回包格式。
void OSDECProfileGetRequest::decode_json(JSONObj* obj) {
  // 提取配置名，不把它当作池名解析。
  JSONDecoder::decode_json("name", name, obj);
  // 恢复输出选择，调用方据此匹配解析器。
  JSONDecoder::decode_json("format", format, obj);
}

// 按本结构的字段类型重编码配置，数值项不会保持监视器原来的字符串形式。
void OSDECProfileGetReply::dump(Formatter* f) const {
  // 先写入筛选设备所需的类别。
  encode_json("crush-device-class", crush_device_class, f);
  // 分别输出区域层和 OSD 层的故障域类型。
  encode_json("crush-zone-failure-domain", crush_zone_failure_domain, f);
  // 即便输入使用旧键，输出也统一采用带 osd 的新键。
  encode_json("crush-osd-failure-domain", crush_osd_failure_domain, f);
  // 分别保存故障域个数及每个域的 OSD 数，不能互换。
  encode_json("crush-num-osd-failure-domains", crush_num_osd_failure_domains, f);
  encode_json("crush-osds-per-failure-domain", crush_osds_per_failure_domain,
              f);
  // 标明放置规则使用的根节点。
  encode_json("crush-root", crush_root, f);
  // 输出解释其余编码参数所需的插件名。
  encode_json("plugin", plugin, f);
  // 数据和校验分片数直接写出，零值也不会省略。
  encode_json("k", k, f);
  encode_json("m", m, f);
  // 局部修复分组、字长和冗余参数只在各自有值时输出。
  encode_json("l", l, f);
  encode_json("w", w, f);
  encode_json("c", c, f);
  // 保留编码分组的字节数和算法选择。
  encode_json("packetsize", packetsize, f);
  encode_json("technique", technique, f);
  // 分层定义和分片映射均按原始文本传递。
  encode_json("layers", layers, f);
  encode_json("mapping", mapping, f);
  // 使用插件约定的连字符键输出分片对齐选项。
  encode_json("jerasure-per-chunk-alignment", jerasure_per_chunk_alignment, f);
}

// 兼容两代故障域名称，并把监视器返回的参数文本转换为成员类型。
void OSDECProfileGetReply::decode_json(JSONObj* obj) {
  // 读取设备类别限制，缺键时清空旧类别。
  JSONDecoder::decode_json("crush-device-class", crush_device_class, obj);
  // Read old key first, then let new key override if present
  // 先把旧键写入成员，作为新版域类型缺失时的后备值。
  JSONDecoder::decode_json("crush-failure-domain", crush_osd_failure_domain, obj);
  // 域数量也先按旧键解析，旧值若无法转换会在读取新键前抛错。
  JSONDecoder::decode_json("crush-num-failure-domains",
                           crush_num_osd_failure_domains, obj);
  // 区域故障域独立读取，不参与两代 OSD 键的覆盖。
  JSONDecoder::decode_json("crush-zone-failure-domain", crush_zone_failure_domain, obj);
  // 借助临时字符串承接缺键时的清空操作，保护已读入的旧值。
  std::string new_osd_failure_domain;
  // 判断依据是新键是否成功读到，即使内容为空串也会进入分支。
  if (JSONDecoder::decode_json("crush-osd-failure-domain", new_osd_failure_domain, obj)) {
    // 用新版域类型替换旧值，不影响域数量的选择。
    crush_osd_failure_domain = new_osd_failure_domain;
  }
  // 单独暂存新版数量，避免缺键时把旧数量清零。
  int new_num_osd_failure_domains = 0;
  // 新键缺失才保留旧数量，转换失败会抛错而非回退。
  if (JSONDecoder::decode_json("crush-num-osd-failure-domains", new_num_osd_failure_domains, obj)) {
    // 显式给出的零也优先于旧键中的非零值。
    crush_num_osd_failure_domains = new_num_osd_failure_domains;
  }
  // 每个故障域的 OSD 数使用独立键，无需随域数量切换键名。
  JSONDecoder::decode_json("crush-osds-per-failure-domain",
                           crush_osds_per_failure_domain, obj);
  // 读取规则根节点和解释配置的插件名。
  JSONDecoder::decode_json("crush-root", crush_root, obj);
  JSONDecoder::decode_json("plugin", plugin, obj);
  // 将分片数从文本转为整数，缺键得零，插件约束不在这里检查。
  JSONDecoder::decode_json("k", k, obj);
  JSONDecoder::decode_json("m", m, obj);
  // 插件特有的分组、字长和冗余参数缺失时各自保持无值。
  JSONDecoder::decode_json("l", l, obj);
  JSONDecoder::decode_json("w", w, obj);
  JSONDecoder::decode_json("c", c, obj);
  // 按无符号字节数读取分组大小。
  JSONDecoder::decode_json("packetsize", packetsize, obj);
  // 保存算法名及分层、映射描述，不在此展开插件语法。
  JSONDecoder::decode_json("technique", technique, obj);
  JSONDecoder::decode_json("layers", layers, obj);
  JSONDecoder::decode_json("mapping", mapping, obj);
  // 将分片对齐开关转成可选布尔值，保留未指定状态。
  JSONDecoder::decode_json("jerasure-per-chunk-alignment",
                           jerasure_per_chunk_alignment, obj);
}

// 将纠删码配置写成监视器接受的参数列表。
void OSDECProfileSetRequest::dump(Formatter* f) const {
  // 选择配置写入分支，不直接创建引用该配置的池。
  encode_json("prefix", "osd erasure-code-profile set", f);
  // 按名称指定要写入的配置。
  encode_json("name", name, f);
  // 把每项参数作为单独的数组元素，保留值中的分隔符。
  encode_json("profile", profile, f);
  // 强制开关是普通布尔量，即使为假也会输出。
  encode_json("force", force, f);
}

// 恢复配置名和参数列表，不执行插件校验。
void OSDECProfileSetRequest::decode_json(JSONObj* obj) {
  // 读取本次写入所针对的配置名称。
  JSONDecoder::decode_json("name", name, obj);
  // 先清空旧数组，再按输入次序保存参数文本。
  JSONDecoder::decode_json("profile", profile, obj);
  // 未提供强制选项时普通布尔量恢复为假。
  JSONDecoder::decode_json("force", force, obj);
}

// 将纠删码池参数写入通用建池命令。
void OSDECPoolCreateRequest::dump(Formatter* f) const {
  // 前缀只选择创建操作，池类型另由参数指定。
  encode_json("prefix", "osd pool create", f);
  // 传递新池名称和调用方指定的池类型。
  encode_json("pool", pool, f);
  encode_json("pool_type", pool_type, f);
  // 显式传递初始放置组数和参与放置计算的数量。
  encode_json("pg_num", pg_num, f);
  encode_json("pgp_num", pgp_num, f);
  // 按名称引用配置，命令中不嵌套插件参数列表。
  encode_json("erasure_code_profile", erasure_code_profile, f);
}

// 从建池命令取出本结构支持的参数子集。
void OSDECPoolCreateRequest::decode_json(JSONObj* obj) {
  // 恢复池名和类型，不因结构用于纠删码就强制改写类型。
  JSONDecoder::decode_json("pool", pool, obj);
  JSONDecoder::decode_json("pool_type", pool_type, obj);
  // 两项计数独立解码，缺键时取零，不互相补值。
  JSONDecoder::decode_json("pg_num", pg_num, obj);
  JSONDecoder::decode_json("pgp_num", pgp_num, obj);
  // 保存配置引用，后续仍需由监视器核实是否存在。
  JSONDecoder::decode_json("erasure_code_profile", erasure_code_profile, obj);
}

// 按调用方实际提供的选项构造迁移命令。
void OSDPoolMigrateRequest::dump(Formatter* f) const {
  // 选择迁移分支，使监视器按现有池状态检查请求。
  encode_json("prefix", "osd pool migrate", f);
  // 指出参与迁移的池，其他选项描述目标设置。
  encode_json("pool", pool, f);
  // 未指定时省略放置组数，避免被监视器视为显式覆盖。
  encode_json("pg_num", pg_num, f);
  // 即使值为假，写出此键也会影响继承参数的互斥检查。
  encode_json("enable_ec_optimizations", enable_ec_optimizations, f);
  // 迁移确认独立于目标布局参数。
  encode_json("yes_i_really_mean_it", yes_i_really_mean_it, f);
  // 请求继承时仍会编码其余有值的参数，冲突由监视器拒绝。
  encode_json("inherit_params", inherit_params, f);
  // 显式布局可指定池类型及纠删码配置名。
  encode_json("pool_type", pool_type, f);
  encode_json("erasure_code_profile", erasure_code_profile, f);
  // 按需写出目标副本数，省略与传零的语义不同。
  encode_json("size", size, f);
}

// 逐项还原迁移请求，保留调用方显式设置的选项。
void OSDPoolMigrateRequest::decode_json(JSONObj* obj) {
  // 以池名确定请求对象，放置组数可单独缺省。
  JSONDecoder::decode_json("pool", pool, obj);
  JSONDecoder::decode_json("pg_num", pg_num, obj);
  // 保留优化开关的三种状态，避免把缺省变成显式关闭。
  JSONDecoder::decode_json("enable_ec_optimizations", enable_ec_optimizations, obj);
  // 分别读取风险确认和参数继承，确认不代表要求继承。
  JSONDecoder::decode_json("yes_i_really_mean_it", yes_i_really_mean_it, obj);
  JSONDecoder::decode_json("inherit_params", inherit_params, obj);
  // 恢复目标类型、配置引用和副本数，不在此套用源池默认值。
  JSONDecoder::decode_json("pool_type", pool_type, obj);
  JSONDecoder::decode_json("erasure_code_profile", erasure_code_profile, obj);
  JSONDecoder::decode_json("size", size, obj);
}

// 将集群级标志设置写成不带池名的命令。
void OSDSetRequest::dump(Formatter* f) const {
  // 前缀确定设置方向，清除标志需要其他命令。
  encode_json("prefix", "osd set", f);
  // 传递标志名称，让监视器选择对应的处理分支。
  encode_json("key", key, f);
  // 仅在指定时附加风险确认。
  encode_json("yes_i_really_mean_it", yes_i_really_mean_it, f);
}

// 提取标志设置参数，不在本地修改 OSD 映射。
void OSDSetRequest::decode_json(JSONObj* obj) {
  // 保留标志原名，不在解码时转换为位掩码。
  JSONDecoder::decode_json("key", key, obj);
  // 缺键时清除旧请求留下的确认值。
  JSONDecoder::decode_json("yes_i_really_mean_it", yes_i_really_mean_it, obj);
}

void InjectECParityRead::dump(Formatter* f) const {
  encode_json("prefix", "injectparityread", f);
  encode_json("pool", pool, f);
  encode_json("objname", objname, f);
}

void InjectECParityRead::decode_json(JSONObj* obj) {
  JSONDecoder::decode_json("pool", pool, obj);
  JSONDecoder::decode_json("objname", objname, obj);
}

void InjectECClearParityRead::dump(Formatter* f) const {
  encode_json("prefix", "injectclearparityread", f);
  encode_json("pool", pool, f);
  encode_json("objname", objname, f);
}

void InjectECClearParityRead::decode_json(JSONObj* obj) {
  JSONDecoder::decode_json("pool", pool, obj);
  JSONDecoder::decode_json("objname", objname, obj);
}

// 构造池应用启用请求，监视器在池上登记应用名称。
void OSDEnableApplicationRequest::dump(Formatter* f) const {
  // 固定选择启用分支，附加键值也不会触发元数据设置分支。
  encode_json("prefix", "osd pool application enable", f);
  // 以池名和应用名共同定位登记项。
  encode_json("pool", pool, f);
  encode_json("app", app, f);
  // 已有其他应用时，监视器要求确认后才允许新增。
  encode_json("yes_i_really_mean_it", yes_i_really_mean_it, f);
  // 两个可选字段分别输出，启用新应用时监视器仍创建空元数据表。
  encode_json("key", key, f);
  encode_json("value", value, f);
}

// 还原应用登记参数，不根据元数据字段推断命令类型。
void OSDEnableApplicationRequest::decode_json(JSONObj* obj) {
  // 读取目标池与待启用的应用名。
  JSONDecoder::decode_json("pool", pool, obj);
  JSONDecoder::decode_json("app", app, obj);
  // 保留是否明确确认的信息，缺失时不沿用旧值。
  JSONDecoder::decode_json("yes_i_really_mean_it", yes_i_really_mean_it, obj);
  // 键和值独立解码，缺少其中一项不会自动补齐另一项。
  JSONDecoder::decode_json("key", key, obj);
  JSONDecoder::decode_json("value", value, obj);
}