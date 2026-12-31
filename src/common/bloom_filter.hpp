// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 *******************************************************************
 *                                                                 *
 *                        Open Bloom Filter                        *
 *                                                                 *
 * Author: Arash Partow - 2000                                     *
 * URL: http://www.partow.net/programming/hashfunctions/index.html *
 *                                                                 *
 * Copyright notice:                                               *
 * Free use of the Open Bloom Filter Library is permitted under    *
 * the guidelines and in accordance with the most current version  *
 * of the Boost Software License, Version 1.0                      *
 * http://www.opensource.org/licenses/bsl1.0.html                  *
 *                                                                 *
 *******************************************************************
*/


#ifndef COMMON_BLOOM_FILTER_HPP
#define COMMON_BLOOM_FILTER_HPP

#include <cmath>

#include "include/encoding.h"
#include "include/mempool.h"

// 字节内从低位开始编号，掩码同时用于插入和查询。
static const unsigned char bit_mask[CHAR_BIT] = {
  0x01,  //00000001
  0x02,  //00000010
  0x04,  //00000100
  0x08,  //00001000
  0x10,  //00010000
  0x20,  //00100000
  0x40,  //01000000
  0x80   //10000000
};

// 过滤器只保存散列落点，多个对象可能共享同一组位。
class bloom_filter
{
protected:

  // 每个盐和散列中间值使用无符号整数。
  using bloom_type = unsigned int;
  // 每个存储单元容纳一个字节的标志位。
  using cell_type = unsigned char;
  // 位表通过专用内存池分配，随向量释放。
  using table_type = mempool::bloom_filter::vector<cell_type>;

  // 插入和查询必须复用相同的盐序列。
  std::vector<bloom_type> salt_;     ///< vector of salts
  // 不保存键本身，同字节置位是普通读改写，调用方需协调并发访问。
  table_type          bit_table_;    ///< bit map
  // 编码只保存盐的数量和种子，解码时重建序列。
  std::size_t         salt_count_;   ///< number of salts
  // 当前表长按字节计，压缩成功后随新表缩小。
  std::size_t         table_size_;   ///< bit table size in bytes
  // 重复插入也会累计，供命中集判断是否需要归档。
  std::size_t         insert_count_;  ///< insertion count
  // 预计不同键的数量用于选表长和判断容量。
  std::size_t         target_element_count_;  ///< target number of unique insertions
  // 保存实际采用的种子，供解码重放。
  std::size_t         random_seed_;  ///< random seed

public:

  // 默认对象留待解码，尚无可寻址的位表。
  bloom_filter()
    : salt_count_(0),
      table_size_(0),
      insert_count_(0),
      target_element_count_(0),
      random_seed_(0)
  {}

  // 根据预计键数与目标误报率选择存储参数。
  bloom_filter(const std::size_t& predicted_inserted_element_count,
	       const double& false_positive_probability,
	       const std::size_t& random_seed)
    : insert_count_(0),
      target_element_count_(predicted_inserted_element_count),
      // 零种子被替换为固定值，便于重建相同的散列位置。
      random_seed_((random_seed) ? random_seed : 0xA5A5A5A5)
  {
    // 此处只断言概率为正，调用方还需提供合理的概率和容量。
    ceph_assert(false_positive_probability > 0.0);
    // 同时选择散列次数和位表字节数。
    std::tie(salt_count_, table_size_) =
      find_optimal_parameters(predicted_inserted_element_count,
			      false_positive_probability);
    // 按选出的参数生成盐并分配位表。
    init();
  }

  // 已知散列次数和字节数时直接采用指定布局。
  bloom_filter(const std::size_t& salt_count,
	       std::size_t table_size,
	       const std::size_t& random_seed,
	       std::size_t target_element_count)
    : salt_count_(salt_count),
      table_size_(table_size),
      insert_count_(0),
      target_element_count_(target_element_count),
      random_seed_((random_seed) ? random_seed : 0xA5A5A5A5)
  {
    // 显式布局也要初始化盐和空位表。
    init();
  }

  // 构造阶段以空盐表为起点，重复调用会继续追加盐。
  void init() {
    // 先确定各轮散列的初值。
    generate_unique_salt();
    // 新分配的字节全部清零，表示尚未命中。
    bit_table_.resize(table_size_, static_cast<unsigned char>(0x00));
  }

  // 复制构造沿用赋值路径以保持位表和散列参数一致。
  bloom_filter(const bloom_filter& filter)
  {
    this->operator=(filter);
  }

  // 将计数、位表及其解释所需的盐一起复制。
  bloom_filter& operator = (const bloom_filter& filter)
  {
    // 自赋值时跳过容器复制。
    if (this != &filter) {
      salt_count_ = filter.salt_count_;
      table_size_ = filter.table_size_;
      insert_count_ = filter.insert_count_;
      target_element_count_ = filter.target_element_count_;
      random_seed_ = filter.random_seed_;
      // 两个向量各自持有副本，后续置位互不影响。
      bit_table_ = filter.bit_table_;
      salt_ = filter.salt_;
    }
    return *this;
  }

  // 经基类指针销毁时一并释放派生类的压缩历史。
  virtual ~bloom_filter() = default;

  // 逻辑取反检查是否分配了表，已清空的非零长度表仍可用。
  inline bool operator!() const
  {
    return (0 == table_size_);
  }

  // 复用原表容量和盐，只重置命中记录。
  inline void clear()
  {
    std::fill(bit_table_.begin(), bit_table_.end(),
	      static_cast<unsigned char>(0x00));
    // 同时重置用于判断归档阈值的插入次数。
    insert_count_ = 0;
  }

  // 命中集传入对象散列，每次调用只计一次插入。
  /**
   * insert a u32 into the set
   *
   * NOTE: the internal hash is weak enough that consecutive inputs do
   * not achieve the desired fpp.  Well-mixed values should be used
   * here (e.g., put rjhash(x) into the filter instead of just x).
   *
   * @param val integer value to insert
   */
  inline void insert(uint32_t val) {
    // 每个盐产生一个落点，派生类会在定位时重放压缩历史。
    for (auto salt : salt_) {
      auto [bit_index, bit] = compute_indices(hash_ap(val, salt));
      // 高位选择字节，低三位选择掩码，按位或保留其他键的记录。
      bit_table_[bit_index >> 3] |= bit_mask[bit];
    }
    // 即使所有位原先都已置位也增加计数。
    ++insert_count_;
  }

  // 按显式字节长度插入二进制键，允许中间包含零字节。
  inline void insert(const unsigned char* key_begin, const std::size_t& length)
  {
    // 用同一段输入分别计算各个盐对应的位置。
    for (auto salt : salt_) {
      auto [bit_index, bit] = compute_indices(hash_ap(key_begin, length, salt));
      // 将本轮命中并入原字节。
      bit_table_[bit_index >> 3] |= bit_mask[bit];
    }
    // 完成全部散列后再累计一个键。
    ++insert_count_;
  }

  // 字符串按实际长度插入，不计结尾的空字符。
  inline void insert(const std::string& key)
  {
    insert(reinterpret_cast<const unsigned char*>(key.c_str()),key.size());
  }

  // 字符缓冲区直接按调用方指定的字节数读取。
  inline void insert(const char* data, const std::size_t& length)
  {
    insert(reinterpret_cast<const unsigned char*>(data),length);
  }

  // 逐项分派到对应键类型的插入重载。
  template<typename InputIterator>
  inline void insert(const InputIterator begin, const InputIterator end)
  {
    InputIterator itr = begin;
    // 半开区间为空时不改变计数。
    while (end != itr)
    {
      insert(*(itr++));
    }
  }

  // 查询对象散列时任意一个落点缺失即可排除命中。
  /**
   * check if a u32 is contained by set
   *
   * NOTE: the internal hash is weak enough that consecutive inputs do
   * not achieve the desired fpp.  Well-mixed values should be used
   * here (e.g., put rjhash(x) into the filter instead of just x).
   *
   * @param val integer value to query
   * @returns true if value is (probably) in the set, false if it definitely is not
   */
  inline virtual bool contains(uint32_t val) const
  {
    // 未分配表时直接返回，避免以零为模。
    if (table_size_ == 0) {
      return false;
    }
    // 逐轮复用插入时的盐和下标换算。
    for (auto salt : salt_) {
      auto [bit_index, bit] = compute_indices(hash_ap(val, salt));
      // 只检查当前目标位，其他位已置位不能替代它。
      if ((bit_table_[bit_index >> 3] & bit_mask[bit]) != bit_mask[bit]) {
        return false;
      }
    }
    // 所有位均存在仍可能来自不同对象的碰撞。
    return true;
  }

  // 二进制键的查询必须与插入时使用相同的长度。
  inline virtual bool contains(const unsigned char* key_begin, const std::size_t length) const
  {
    // 空表没有可检查的字节。
    if (table_size_ == 0) {
      return false;
    }
    // 对每个盐重新扫描该键，发现缺位就停止。
    for (auto salt : salt_) {
      auto [bit_index, bit] = compute_indices(hash_ap(key_begin, length, salt));
      // 掩码未命中足以排除这个键。
      if ((bit_table_[bit_index >> 3] & bit_mask[bit]) != bit_mask[bit]) {
        return false;
      }
    }
    // 通过所有检查只表示可能存在。
    return true;
  }

  // 字符串查询保留内嵌零字节。
  inline bool contains(const std::string& key) const
  {
    return contains(reinterpret_cast<const unsigned char*>(key.c_str()),key.size());
  }

  // 按指定长度检查字符缓冲区，无需终止符。
  inline bool contains(const char* data, const std::size_t& length) const
  {
    return contains(reinterpret_cast<const unsigned char*>(data),length);
  }

  // 返回第一个确定缺失的键所在位置。
  template<typename InputIterator>
  inline InputIterator contains_all(const InputIterator begin, const InputIterator end) const
  {
    InputIterator itr = begin;
    // 从区间起点依次验证，首个失败立即结束。
    while (end != itr)
    {
      if (!contains(*itr))
      {
        return itr;
      }
      ++itr;
    }
    // 到达尾端表示没有发现缺失，也涵盖空区间。
    return end;
  }

  // 返回第一个可能存在的键，允许误报。
  template<typename InputIterator>
  inline InputIterator contains_none(const InputIterator begin, const InputIterator end) const
  {
    InputIterator itr = begin;
    // 逐项排除，遇到可能命中的位置就交回调用方。
    while (end != itr)
    {
      if (contains(*itr))
      {
        return itr;
      }
      ++itr;
    }
    // 所有查询都为假时返回尾端。
    return end;
  }

  // 对外容量按位计，内部表长按字节计。
  inline virtual std::size_t size() const
  {
    return table_size_ * CHAR_BIT;
  }

  // 返回插入次数，重复对象不会去重。
  inline std::size_t element_count() const
  {
    return insert_count_;
  }

  // 达到预计数量就报告已满，插入接口本身仍可继续置位。
  inline bool is_full() const
  {
    return insert_count_ >= target_element_count_;
  }

  /*
   * density of bits set.  inconvenient units, but:
   *    .3  = ~50% target insertions
   *    .5  = 100% target insertions, "perfectly full"
   *    .75 = 200% target insertions
   *   1.0  = all bits set... infinite insertions
   */
  // 返回置位数占总位数的比例，要求表长非零。
  double density() const;

  // 以半数位置已用对应目标键数作线性估算。
  virtual inline double approx_unique_element_count() const {
    // this is not a very good estimate; a better solution should have
    // some asymptotic behavior as density() approaches 1.0.
    return (double)target_element_count_ * 2.0 * density();
  }

  // 按实际插入次数、盐数和当前总位数估计误报率。
  inline double effective_fpp() const
  {
    /*
      Note:
      The effective false positive probability is calculated using the
      designated table size and hash function count in conjunction with
      the current number of inserted elements - not the user defined
      predicated/expected number of inserted elements.
    */
    return std::pow(1.0 - std::exp(-1.0 * salt_.size() * insert_count_ / size()), 1.0 * salt_.size());
  }

  // 借用连续表的首地址，压缩替换表后旧地址失效。
  inline const cell_type* table() const
  {
    return bit_table_.data();
  }

protected:

  // 把散列映射为全表位号和字节内位号。
  virtual std::pair<size_t /* bit_index */,
		    size_t /* bit */>
  compute_indices(const bloom_type& hash) const
  {
    // 非空表的字节数乘八才是取模范围。
    size_t bit_index = hash % (table_size_ << 3);
    // 低三位直接索引单字节掩码表。
    size_t bit = bit_index & 7;
    return {bit_index, bit};
  }

  // 从预定义序列和种子恢复各轮散列初值。
  void generate_unique_salt()
  {
    /*
      Note:
      A distinct hash function need not be implementation-wise
      distinct. In the current implementation "seeding" a common
      hash function with different values seems to be adequate.
    */
    // 常用布局最多从固定表取一百二十八项。
    const unsigned int predef_salt_count = 128;
    static const bloom_type predef_salt[predef_salt_count] = {
      0xAAAAAAAA, 0x55555555, 0x33333333, 0xCCCCCCCC,
      0x66666666, 0x99999999, 0xB5B5B5B5, 0x4B4B4B4B,
      0xAA55AA55, 0x55335533, 0x33CC33CC, 0xCC66CC66,
      0x66996699, 0x99B599B5, 0xB54BB54B, 0x4BAA4BAA,
      0xAA33AA33, 0x55CC55CC, 0x33663366, 0xCC99CC99,
      0x66B566B5, 0x994B994B, 0xB5AAB5AA, 0xAAAAAA33,
      0x555555CC, 0x33333366, 0xCCCCCC99, 0x666666B5,
      0x9999994B, 0xB5B5B5AA, 0xFFFFFFFF, 0xFFFF0000,
      0xB823D5EB, 0xC1191CDF, 0xF623AEB3, 0xDB58499F,
      0xC8D42E70, 0xB173F616, 0xA91A5967, 0xDA427D63,
      0xB1E8A2EA, 0xF6C0D155, 0x4909FEA3, 0xA68CC6A7,
      0xC395E782, 0xA26057EB, 0x0CD5DA28, 0x467C5492,
      0xF15E6982, 0x61C6FAD3, 0x9615E352, 0x6E9E355A,
      0x689B563E, 0x0C9831A8, 0x6753C18B, 0xA622689B,
      0x8CA63C47, 0x42CC2884, 0x8E89919B, 0x6EDBD7D3,
      0x15B6796C, 0x1D6FDFE4, 0x63FF9092, 0xE7401432,
      0xEFFE9412, 0xAEAEDF79, 0x9F245A31, 0x83C136FC,
      0xC3DA4A8C, 0xA5112C8C, 0x5271F491, 0x9A948DAB,
      0xCEE59A8D, 0xB5F525AB, 0x59D13217, 0x24E7C331,
      0x697C2103, 0x84B0A460, 0x86156DA9, 0xAEF2AC68,
      0x23243DA5, 0x3F649643, 0x5FA495A8, 0x67710DF8,
      0x9A6C499E, 0xDCFB0227, 0x46A43433, 0x1832B07A,
      0xC46AFF3C, 0xB9C8FFF0, 0xC9500467, 0x34431BDF,
      0xB652432B, 0xE367F12B, 0x427F4C1B, 0x224C006E,
      0x2E7E5A89, 0x96F99AA5, 0x0BEB452A, 0x2FD87C39,
      0x74B2E1FB, 0x222EFD24, 0xF357F60C, 0x440FCB1E,
      0x8BBE030F, 0x6704DC29, 0x1144D12F, 0x948B1355,
      0x6D8FD7E9, 0x1C11A014, 0xADD1592F, 0xFB3C712E,
      0xFC77642F, 0xF9C4CE8C, 0x31312FB9, 0x08B0DD79,
      0x318FA6E7, 0xC040D23D, 0xC0589AA7, 0x0CA5C075,
      0xF874B172, 0x0CF914D5, 0x784D3280, 0x4E8CFEBC,
      0xC569F575, 0xCDB2A091, 0x2CC016B4, 0x5C5F4421
    };

    // 预定义项足够时只复制所需前缀。
    if (salt_count_ <= predef_salt_count)
    {
      std::copy(predef_salt,
		predef_salt + salt_count_,
		std::back_inserter(salt_));
       // 按顺序原地混合，回绕时可能读到已经更新的项。
       for (unsigned int i = 0; i < salt_.size(); ++i)
       {
        /*
          Note:
          This is done to integrate the user defined random seed,
          so as to allow for the generation of unique bloom filter
          instances.
        */
        // 将种子与相隔三项的盐组合，解码必须沿用相同顺序。
        salt_[i] = salt_[i] * salt_[(i + 3) % salt_.size()] + random_seed_;
       }
    }
    else
    {
      // 超出预定义数量时先保留整张原表。
      std::copy(predef_salt,predef_salt + predef_salt_count,
		std::back_inserter(salt_));
      // 此分支重设进程共享的随机序列，其他随机调用可能影响后续取值。
      srand(static_cast<unsigned int>(random_seed_));
      // 持续补足缺少的盐，重复候选不占名额。
      while (salt_.size() < salt_count_)
      {
        bloom_type current_salt = static_cast<bloom_type>(rand()) * static_cast<bloom_type>(rand());
        // 零值直接丢弃。
        if (0 == current_salt)
	  continue;
        // 只把尚未出现的候选追加到末端。
        if (salt_.end() == std::find(salt_.begin(), salt_.end(), current_salt))
        {
          salt_.push_back(current_salt);
        }
      }
    }
  }

  // 在候选散列次数中寻找理论所需位数最小的组合。
  static std::pair<std::size_t /* salt_count */,
		   std::size_t /* table_size */>
  find_optimal_parameters(std::size_t target_insert_count,
			  double target_fpp)
  {
    /*
      Note:
      The following will attempt to find the number of hash functions
      and minimum amount of storage bits required to construct a bloom
      filter consistent with the user defined false positive probability
      and estimated element insertion count.
    */

    // 先用无穷大作上界，记录当前最优位数及对应次数。
    double min_m = std::numeric_limits<double>::infinity();
    double min_k = 0.0;
    double curr_m = 0.0;
    double k = 1.0;
    // 枚举一到九百九十九次散列。
    while (k < 1000.0)
    {
      // 固定散列次数后由目标误报率反推所需位数。
      double numerator  = (- k * target_insert_count);
      double denominator = std::log(1.0 - std::pow(target_fpp, 1.0 / k));
      curr_m = numerator / denominator;

      // 仅在所需空间更小时替换最优解，平局保留较少次数。
      if (curr_m < min_m)
      {
        min_m = curr_m;
        min_k = k;
      }
      k += 1.0;
    }

    // 先截去小数部分，再把整数位数补齐到整字节。
    size_t salt_count = static_cast<std::size_t>(min_k);
    size_t t = static_cast<std::size_t>(min_m);
    t += (((t & 7) != 0) ? (CHAR_BIT - (t & 7)) : 0);
    // 返回给分配器的长度以字节计。
    size_t table_size = t >> 3;
    return {salt_count, table_size};
  }

  // 整数键从高字节到低字节依次混入盐，与主机内存字节序无关。
  inline bloom_type hash_ap(uint32_t val, bloom_type hash) const
  {
    hash ^=    (hash <<  7) ^  ((val & 0xff000000) >> 24) * (hash >> 3);
    hash ^= (~((hash << 11) + (((val & 0xff0000) >> 16) ^ (hash >> 5))));
    hash ^=    (hash <<  7) ^  ((val & 0xff00) >> 8) * (hash >> 3);
    hash ^= (~((hash << 11) + (((val & 0xff)) ^ (hash >> 5))));
    return hash;
  }

  // 字节串按输入顺序交替应用两种混合运算。
  inline bloom_type hash_ap(const unsigned char* begin, std::size_t remaining_length, bloom_type hash) const
  {
    const unsigned char* itr = begin;

    // 每次展开四字节，保留下一轮的散列状态。
    while (remaining_length >= 4)
    {
      hash ^=    (hash <<  7) ^  (*itr++) * (hash >> 3);
      hash ^= (~((hash << 11) + ((*itr++) ^ (hash >> 5))));
      hash ^=    (hash <<  7) ^  (*itr++) * (hash >> 3);
      hash ^= (~((hash << 11) + ((*itr++) ^ (hash >> 5))));
      remaining_length -= 4;
    }

    // 对不足四字节的尾部先消耗一对字节。
    while (remaining_length >= 2)
    {
      hash ^=    (hash <<  7) ^  (*itr++) * (hash >> 3);
      hash ^= (~((hash << 11) + ((*itr++) ^ (hash >> 5))));
      remaining_length -= 2;
    }

    // 奇数长度最后还需混入单个字节。
    if (remaining_length)
    {
      hash ^= (hash <<  7) ^ (*itr) * (hash >> 3);
    }

    return hash;
  }

public:
  // 保存重建过滤器所需的参数和原始位表。
  void encode(ceph::buffer::list& bl) const;
  // 从输入恢复可查询状态，错误由底层解码抛出。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<bloom_filter> generate_test_instances();
};
WRITE_CLASS_ENCODER(bloom_filter)


// 压缩通过循环折叠字节合并命中，后续查询需要逐次重放取模。
class compressible_bloom_filter : public bloom_filter
{
public:

  // 默认构造尚无长度历史，需先解码才能读取末项。
  compressible_bloom_filter() : bloom_filter() {}

  // 自动选表后保存首次散列使用的原始字节数。
  compressible_bloom_filter(const std::size_t& predicted_element_count,
			    const double& false_positive_probability,
			    const std::size_t& random_seed)
    : bloom_filter(predicted_element_count, false_positive_probability, random_seed)
  {
    // 初始长度也是后续估算压缩比例的分母。
    size_list.push_back(table_size_);
  }

  // 指定布局同样需要记录压缩前的长度。
  compressible_bloom_filter(const std::size_t& salt_count,
			    std::size_t table_size,
			    const std::size_t& random_seed,
			    std::size_t target_count)
    : bloom_filter(salt_count, table_size, random_seed, target_count)
  {
    // 从第一张表开始建立取模顺序。
    size_list.push_back(table_size_);
  }

  // 取最近一次表长并换算为位数。
  inline std::size_t size() const override
  {
    return size_list.back() * CHAR_BIT;
  }

  // 按保留比例缩小位表，拒绝时保留原布局。
  inline bool compress(const double& target_ratio)
  {
    // 空表没有可折叠的数据。
    if (bit_table_.empty())
      return false;

    // 比例必须严格介于零和一之间，参数使用小数。
    if ((0.0 >= target_ratio) || (target_ratio >= 1.0))
    {
      return false;
    }

    // 以当前表而非初始表为基准计算本次长度。
    std::size_t original_table_size = size_list.back();
    std::size_t new_table_size = static_cast<std::size_t>(size_list.back() * target_ratio);

    // 截断到整字节后至少保留一字节且必须实际缩小。
    if ((!new_table_size) || (new_table_size >= original_table_size))
    {
      return false;
    }

    // 先分配候选表并复制可直接保留的前缀。
    table_type tmp(new_table_size);
    std::copy(bit_table_.begin(), bit_table_.begin() + new_table_size, tmp.begin());
    // 从原表未复制的第一个字节开始折叠。
    auto itr = bit_table_.begin() + new_table_size;
    auto end = bit_table_.begin() + original_table_size;
    // 目标游标在新表范围内循环。
    auto itr_tmp = tmp.begin();
    auto itr_end = tmp.begin() + new_table_size;
    // 逐字节合并同余位置，原有置位不会被清除。
    while (end != itr) {
      *(itr_tmp++) |= (*itr++);
      // 写满一轮后回到首字节继续合并。
      if (itr_tmp == itr_end) {
	itr_tmp = tmp.begin();
      }
    }
    // 交换后临时向量负责释放旧表。
    std::swap(bit_table_, tmp);
    // 追加本次模数并同步基类使用的当前字节数。
    size_list.push_back(new_table_size);
    table_size_ = new_table_size;

    return true;
  }

  // 用当前表与初始表的长度比修正密度估算，仍可能低估。
  inline double approx_unique_element_count() const override {
    // this is not a very good estimate; a better solution should have
    // some asymptotic behavior as density() approaches 1.0.
    //
    // the compress() correction is also bad; it tends to under-estimate.
    return (double)target_element_count_ * 2.0 * density() * (double)size_list.back() / (double)size_list.front();
  }

private:

  // 压缩后查询必须沿用每一轮的映射次序。
  std::pair<size_t /* bit_index */,
	    size_t /* bit */>
  compute_indices(const bloom_type& hash) const final
  {
    size_t bit_index = hash;
    // 先按原表定位再逐次折叠，直接按最终长度取模可能找错位置。
    for (auto size : size_list) {
      bit_index %= size << 3;
    }
    // 按整字节折叠不会改变字节内的掩码位置。
    size_t bit = bit_index & 7;
    return {bit_index, bit};
  }

  // 按时间顺序存原始表长和历次成功压缩后的字节数。
  std::vector<std::size_t> size_list;
public:
  // 在基础位表之后保存全部历史长度。
  void encode(ceph::bufferlist& bl) const;
  // 读回历史才能按原来的折叠路径查询。
  void decode(ceph::bufferlist::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<compressible_bloom_filter> generate_test_instances();
};
WRITE_CLASS_ENCODER(compressible_bloom_filter)

#endif


/*
  Note 1:
  If it can be guaranteed that CHAR_BIT will be of the form 2^n then
  the following optimization can be used:

  bit_table_[bit_index >> n] |= bit_mask[bit_index & (CHAR_BIT - 1)];

  Note 2:
  For performance reasons where possible when allocating memory it should
  be aligned (aligned_alloc) according to the architecture being used.
*/
