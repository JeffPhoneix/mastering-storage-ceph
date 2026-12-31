// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_OS_BLUESTORE_CHECKSUMMER
#define CEPH_OS_BLUESTORE_CHECKSUMMER

#include "include/buffer.h"
#include "include/byteorder.h"
#include "include/ceph_assert.h"

#include "xxHash/xxhash.h"

// 按逻辑块独立计算校验值，输入可以跨多个缓冲段，输出按块号连续排列。
class Checksummer {
public:
  // 算法编号同时用于选择计算实现和解释已有校验字节。
  enum CSumType {
    // 零留给未配置状态，显式禁用校验也需要独立编号。
    CSUM_NONE = 1,	//intentionally set to 1 to be aligned with OSDMnitor's pool_opts_t handling - it treats 0 as unset while we need to distinguish none and unset cases
    // 两种 xxHash 的种子和结果各自采用对应位宽。
    CSUM_XXHASH32 = 2,
    CSUM_XXHASH64 = 3,
    // 完整 CRC32C 和两个截短版本都先执行 32 位计算。
    CSUM_CRC32C = 4,
    CSUM_CRC32C_16 = 5, // low 16 bits of crc32c
    CSUM_CRC32C_8 = 6,  // low 8 bits of crc32c
    // 标记编号上界，不对应可调用的算法。
    CSUM_MAX,
  };
  // 将已知编号映射为配置名，未知值只提供占位文本。
  static const char *get_csum_type_string(unsigned t) {
    switch (t) {
    case CSUM_NONE: return "none";
    case CSUM_XXHASH32: return "xxhash32";
    case CSUM_XXHASH64: return "xxhash64";
    case CSUM_CRC32C: return "crc32c";
    case CSUM_CRC32C_16: return "crc32c_16";
    case CSUM_CRC32C_8: return "crc32c_8";
    default: return "???";
    }
  }
  // 按完整小写名称解析算法，显式禁用与解析失败分开返回。
  static int get_csum_string_type(const std::string &s) {
    // 只有明确指定 none 才选择禁用编号。
    if (s == "none")
      return CSUM_NONE;
    // 按名称中的位宽选择 xxHash 状态和结果类型。
    if (s == "xxhash32")
      return CSUM_XXHASH32;
    if (s == "xxhash64")
      return CSUM_XXHASH64;
    // 无后缀时保留全部 CRC 位，后缀指定保留的低位数。
    if (s == "crc32c")
      return CSUM_CRC32C;
    if (s == "crc32c_16")
      return CSUM_CRC32C_16;
    if (s == "crc32c_8")
      return CSUM_CRC32C_8;
    // 未知名称不能当作未配置或禁用处理。
    return -EINVAL;
  }

  // 按种子类型确定输入需要的字节数，截短 CRC 仍取四字节种子。
  static size_t get_csum_init_value_size(int csum_type) {
    switch (csum_type) {
    // 禁用校验时不消耗种子字节。
    case CSUM_NONE: return 0;
    case CSUM_XXHASH32: return sizeof(xxhash32::init_value_t);
    case CSUM_XXHASH64: return sizeof(xxhash64::init_value_t);
    case CSUM_CRC32C: return sizeof(crc32c::init_value_t);
    case CSUM_CRC32C_16: return sizeof(crc32c_16::init_value_t);
    case CSUM_CRC32C_8: return sizeof(crc32c_8::init_value_t);
    // 未知编号没有可推断的种子长度。
    default: return 0;
    }
  }
  // 返回每块结果占用的字节数，调用方据此分配整张校验表。
  static size_t get_csum_value_size(int csum_type) {
    switch (csum_type) {
    case CSUM_NONE: return 0;
    case CSUM_XXHASH32: return 4;
    case CSUM_XXHASH64: return 8;
    case CSUM_CRC32C: return 4;
    // 截短版本只缩小输出槽位，不缩小计算用的种子。
    case CSUM_CRC32C_16: return 2;
    case CSUM_CRC32C_8: return 1;
    // 零宽度也可能表示未知算法，不能据此断定配置为 none。
    default: return 0;
    }
  }

  // 完整 CRC32C 通过缓冲链迭代器跨段累积。
  struct crc32c {
    // 使用本机整数接收种子，写表时转换为小端四字节值。
    typedef uint32_t init_value_t;
    typedef ceph_le32 value_t;

    // we have no execution context/state.
    // 整数只占用统一算法接口中的状态位置。
    typedef int state_t;
    // 计算由种子启动，无需分配上下文。
    static void init(state_t *state) {
    }
    // 迭代器归外层循环持有，结束时没有额外资源。
    static void fini(state_t *state) {
    }

    // 从当前游标消费一块并返回完整余数。
    static init_value_t calc(
      state_t state,
      init_value_t init_value,
      size_t len,
      ceph::buffer::list::const_iterator& p
      ) {
      // 迭代器在各段之间传递 CRC，返回时已指向下一块。
      return p.crc32c(len, init_value);
    }
  };

  // 以完整 CRC 的低十六位作为每块的校验值。
  struct crc32c_16 {
    // 四字节初值与两字节小端存储值分别定义。
    typedef uint32_t init_value_t;
    typedef ceph_le16 value_t;

    // we have no execution context/state.
    // 这里沿用无状态接口，分段进度由迭代器记录。
    typedef int state_t;
    // 截短只发生在块末，无需初始化额外状态。
    static void init(state_t *state) {
    }
    // 没有为低十六位结果单独分配内存。
    static void fini(state_t *state) {
    }

    // 对整块求 CRC 后再截短，避免每段丢弃高位。
    static init_value_t calc(
      state_t state,
      init_value_t init_value,
      size_t len,
      ceph::buffer::list::const_iterator& p
      ) {
      // 只保留与两字节槽位比较时有效的位。
      return p.crc32c(len, init_value) & 0xffff;
    }
  };

  // 每块仅保存 CRC32C 的最低一个字节。
  struct crc32c_8 {
    // 种子仍为 32 位，单字节结果没有字节序差异。
    typedef uint32_t init_value_t;
    typedef __u8 value_t;

    // we have no execution context/state.
    // 占位状态不保存跨块的余数。
    typedef int state_t;
    // 单字节算法同样由传入的初值启动。
    static void init(state_t *state) {
    }
    // 结果写入调用方的表，无私有缓冲需要回收。
    static void fini(state_t *state) {
    }

    // 先消费指定长度的全部分段，再取低八位。
    static init_value_t calc(
      state_t state,
      init_value_t init_value,
      size_t len,
      ceph::buffer::list::const_iterator& p
      ) {
      // 计算和复核使用同一掩码，比较时高位均为零。
      return p.crc32c(len, init_value) & 0xff;
    }
  };

  // 使用流式 xxHash32 累积物理上不连续的一块数据。
  struct xxhash32 {
    // 种子按 32 位传递，结果以小端形式占四字节。
    typedef uint32_t init_value_t;
    typedef ceph_le32 value_t;

    // 每次批量计算或验证独占一个可重置的状态指针。
    typedef XXH32_state_t *state_t;
    // 在进入块循环前申请一次状态，供各块轮流使用。
    static void init(state_t *s) {
      *s = XXH32_createState();
    }
    // 整批结束或首次失配时释放库分配的状态。
    static void fini(state_t *s) {
      XXH32_freeState(*s);
    }

    // 从统一初值开始，按迭代器实际返回的连续长度更新摘要。
    static init_value_t calc(
      state_t state,
      init_value_t init_value,
      size_t len,
      ceph::buffer::list::const_iterator& p
      ) {
      // 重置上一块的中间值，使各块能独立复核。
      XXH32_reset(state, init_value);
      // 循环直到当前逻辑块的剩余字节全部消费。
      while (len > 0) {
	const char *data;
	// 借用当前段的连续区域，推进量可能小于请求长度。
	size_t l = p.get_ptr_and_advance(len, &data);
	// 立即把这段字节计入同一块的摘要。
	XXH32_update(state, data, l);
	// 只扣除已取到的字节，下一轮继续跨段读取。
	len -= l;
      }
      // 当前块已读完，取出结果供外层写表或比较。
      return XXH32_digest(state);
    }
  };

  // 使用 64 位 xxHash 状态逐段处理同一逻辑块。
  struct xxhash64 {
    // 输入种子占八字节，输出槽位使用小端八字节。
    typedef uint64_t init_value_t;
    typedef ceph_le64 value_t;

    // 状态在本次调用中复用，不在多个请求之间共享。
    typedef XXH64_state_t *state_t;
    // 由库创建可供每块重新初始化的上下文。
    static void init(state_t *s) {
      *s = XXH64_createState();
    }
    // 配对释放创建时取得的 64 位状态。
    static void fini(state_t *s) {
      XXH64_freeState(*s);
    }

    // 累计本块的连续片段并返回 64 位摘要。
    static init_value_t calc(
      state_t state,
      init_value_t init_value,
      size_t len,
      ceph::buffer::list::const_iterator& p
      ) {
      // 为每个块重新装入原始种子，隔离前一块的内容。
      XXH64_reset(state, init_value);
      // 即使块跨越段边界也要读足指定字节数。
      while (len > 0) {
	const char *data;
	// 获取至多剩余长度的连续数据并同步移动游标。
	size_t l = p.get_ptr_and_advance(len, &data);
	// 在下一次取段前把当前片段并入摘要。
	XXH64_update(state, data, l);
	// 按实际处理量收缩剩余范围。
	len -= l;
      }
      // 返回本块的完整结果，状态仍可供后续块重置。
      return XXH64_digest(state);
    }
  };

  // BlueStore 默认把算法种子的所有位设为一，与复核入口一致。
  template<class Alg>
  static int calculate(
    size_t csum_block_size,
    size_t offset,
    size_t length,
    const ceph::buffer::list &bl,
    ceph::buffer::ptr* csum_data
    ) {
    // 让算法的无符号种子类型决定全一值的宽度。
    return calculate<Alg>(-1, csum_block_size, offset, length, bl, csum_data);
  }

  // 按指定初值生成校验表，调用者负责准备输入切片和足够大的输出缓冲。
  template<class Alg>
  static int calculate(
      typename Alg::init_value_t init_value,
      size_t csum_block_size,
      size_t offset,
      size_t length,
      const ceph::buffer::list &bl,
      ceph::buffer::ptr* csum_data) {
    // 块长须非零且数据必须正好覆盖整块，尾部不会自动补零。
    ceph_assert(length % csum_block_size == 0);
    // 按数据字节数确定写入多少个校验槽。
    size_t blocks = length / csum_block_size;
    // 输入已经是目标区间，从链首读取，offset 只定位输出表。
    ceph::buffer::list::const_iterator p = bl.begin();
    // 拒绝比声明长度短的缓冲链，防止取段时无法前进。
    ceph_assert(bl.length() >= length);

    typename Alg::state_t state;
    // 在块循环外初始化算法状态，避免每块重复分配。
    Alg::init(&state);

    // 把区间末端换算为校验表所需字节数，包含起始偏移前的槽位。
    ceph_assert(csum_data->length() >= (offset + length) / csum_block_size *
	   sizeof(typename Alg::value_t));

    // 按算法规定的存储类型解释表首，指针步长等于一个结果的宽度。
    typename Alg::value_t *pv =
      reinterpret_cast<typename Alg::value_t*>(csum_data->c_str());
    // 调用方按块对齐传入字节偏移，除以块长得到首个待写下标。
    pv += offset / csum_block_size;
    // 每轮从同一初值处理下一块，输入游标由算法推进。
    while (blocks--) {
      // 赋给存储类型时完成多字节结果的小端转换。
      *pv = Alg::calc(state, init_value, csum_block_size, p);
      // 下一轮写入紧邻的校验槽。
      ++pv;
    }
    // 所有块写完后归还状态，正常完成返回零。
    Alg::fini(&state);
    return 0;
  }

  // 按默认全一初值逐块复核，返回首个坏块的字节偏移，全部相符返回负一。
  template<class Alg>
  static int verify(
    size_t csum_block_size,
    size_t offset,
    size_t length,
    const ceph::buffer::list &bl,
    const ceph::buffer::ptr& csum_data,
    uint64_t *bad_csum=0
    ) {
    // 验证同样要求非零块长和整块输入。
    ceph_assert(length % csum_block_size == 0);
    // 从传入切片的首字节起算，偏移不在数据上重复应用。
    ceph::buffer::list::const_iterator p = bl.begin();
    // 确保每次重新计算都有完整的块可读。
    ceph_assert(bl.length() >= length);

    typename Alg::state_t state;
    // 为这次复核建立独立状态，成功和失配路径都要结束它。
    Alg::init(&state);

    // 只读访问已有校验表，此处依赖调用者保证表长度足够。
    const typename Alg::value_t *pv =
      reinterpret_cast<const typename Alg::value_t*>(csum_data.c_str());
    // 按区间起点选择首个期望值。
    pv += offset / csum_block_size;
    // 保留包含起始偏移的字节位置，供上层映射到坏块。
    size_t pos = offset;
    // 只要仍有完整数据块，就按顺序与表中对应槽位比较。
    while (length > 0) {
      // 此处固定使用全一初值，不能直接验证任意自定义种子生成的表。
      typename Alg::init_value_t v = Alg::calc(state, -1, csum_block_size, p);
      // 首次不一致即停止，后续块不会被检查。
      if (*pv != v) {
	// 调用方需要时回填本次算出的值，原表中的期望值保持不动。
	if (bad_csum) {
	  *bad_csum = v;
	}
	// 提前返回前也要释放 xxHash 上下文。
	Alg::fini(&state);
	// 零也是有效坏块位置，调用方须以非负值判断失配。
	return pos;
      }
      // 当前块相符后同时推进表下标、字节偏移和剩余长度。
      ++pv;
      pos += csum_block_size;
      length -= csum_block_size;
    }
    // 全部相符时归还状态，不改写可选的坏值输出。
    Alg::fini(&state);
    return -1;  // no errors
  }
};

#endif
