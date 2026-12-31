/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 CERN (Switzerland)
 *
 * Author: Andreas-Joachim Peters <Andreas.Joachim.Peters@cern.ch>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */

// -----------------------------------------------------------------------------
#include <algorithm>
#include <cerrno>
// -----------------------------------------------------------------------------
#include "common/debug.h"
#include "ErasureCodeIsa.h"
#include "include/ceph_assert.h"
using namespace std;
using namespace ceph;

// -----------------------------------------------------------------------------
extern "C" {
#include "isa-l/include/erasure_code.h"
#include "isa-l/include/raid.h"
}
// -----------------------------------------------------------------------------
#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix _prefix(_dout)
// -----------------------------------------------------------------------------

// -----------------------------------------------------------------------------

static ostream&
_prefix(std::ostream* _dout)
{
  return *_dout << "ErasureCodeIsa: ";
}
// -----------------------------------------------------------------------------

// 配置未指定数据片数时，每条带默认分成七个数据片。
const std::string ErasureCodeIsaDefault::DEFAULT_K("7");
// 未指定校验片数时，工厂和解析阶段都按三个校验片处理。
const std::string ErasureCodeIsaDefault::DEFAULT_M("3");


// -----------------------------------------------------------------------------

// 先确定矩阵和分片布局，再准备共享表并保存通用配置。
int
ErasureCodeIsa::init(ErasureCodeProfile &profile, ostream *ss)
{
  int err = 0;
  // 由具体实现校验分片数，必要时改写配置中的技术名。
  err |= parse(profile, ss);
  // 参数失败时不进入表分配阶段，直接让工厂回收实例。
  if (err)
    return err;
  // 用最终参数建立编码资源，避免按回退前的矩阵查表。
  prepare();
  // 基类继续解析放置规则并保存配置，失败时已发布的表仍归插件。
  return ErasureCode::init(profile, ss);
}

// -----------------------------------------------------------------------------

// 将条带数据字节数换算为所有分片统一使用的缓冲区长度。
unsigned int
ErasureCodeIsa::get_chunk_size(unsigned int stripe_width) const
{
  // 取具体实现要求的字节对齐粒度。
  unsigned alignment = get_alignment();
  // 向上整除使最后不足一组的数据也有空间存放。
  unsigned chunk_size = (stripe_width + k - 1) / k;
  dout(20) << "get_chunk_size: chunk_size " << chunk_size
           << " must be modulo " << alignment << dendl;
  // 计算单片长度距离上一个对齐边界多出的字节数。
  unsigned modulo = chunk_size % alignment;
  // 已对齐时不再额外补一整组。
  if (modulo) {
    dout(10) << "get_chunk_size: " << chunk_size
             << " padded to " << chunk_size + alignment - modulo << dendl;
    // 只增加到下一个对齐边界所差的字节。
    chunk_size += alignment - modulo;
  }
  return chunk_size;
}

// -----------------------------------------------------------------------------

// 旧接口先生成全部校验片，基类随后按请求集合删除不需要的结果。
int ErasureCodeIsa::encode_chunks(const set<int> &want_to_encode,
                                  map<int, bufferlist> *encoded)
{
  char *chunks[k + m];
  // 按全局编号从已准备的完整映射取连续地址，前段为数据、后段为校验。
  for (int i = 0; i < k + m; i++)
    chunks[i] = (*encoded)[i].c_str();
  // 以首片长度作为每片字节数，直接写入从编号 k 开始的校验区。
  isa_encode(&chunks[0], &chunks[k], (*encoded)[0].length());
  return 0;
}

// 旧接口由基类先排除所需片已齐的情况，这里恢复输入映射缺少的全部分片。
int ErasureCodeIsa::decode_chunks(const set<int> &want_to_read,
                                  const map<int, bufferlist> &chunks,
                                  map<int, bufferlist> *decoded)
{
  // 输入须非空且各片等长，首个可用片给出恢复长度。
  unsigned blocksize = (*chunks.begin()).second.length();
  // 多留一项存放缺片列表的结束标记。
  int erasures[k + m + 1];
  int erasures_count = 0;
  char *data[k];
  char *coding[m];
  // 依全局编号同时建立有序缺片表和分组指针数组。
  for (int i = 0; i < k + m; i++) {
    // 用原始输入判断是否缺失，基类已给缺片也分配了解码缓冲区。
    if (chunks.find(i) == chunks.end()) {
      erasures[erasures_count] = i;
      erasures_count++;
    }
    // 前 k 个槽既可能引用幸存数据，也可能是待填充目标。
    if (i < k) {
      data[i] = (*decoded)[i].c_str();
    } else {
      // 校验片在独立数组中从零编号，需减去数据片数。
      coding[i - k] = (*decoded)[i].c_str();
    }
  }
  // 以负一封尾，底层遍历时无需额外传入缺片数。
  erasures[erasures_count] = -1;
  // 若没有缺片，基类应已直接返回所需数据。
  ceph_assert(erasures_count > 0);
  // 将重建状态原样交回基类，结果写在解码映射指向的内存中。
  return isa_decode(erasures, data, coding, blocksize);
}

// 将本次切片的输入和输出拼成底层编码所需的完整指针数组。
int ErasureCodeIsa::encode_chunks(const shard_id_map<bufferptr> &in,
                                       shard_id_map<bufferptr> &out)
{
  char *chunks[k + m]; //TODO don't use variable length arrays
  // 未提供的槽先置空，随后统一补齐。
  memset(chunks, 0, sizeof(char*) * (k + m));
  uint64_t size = 0;

  // 输入按分片号定位，映射的遍历次序不决定系数列。
  for (auto &&[shard, ptr] : in) {
    // 首个非零长度确定本次切片的字节数。
    if (size == 0) {
      size = ptr.length();
    } else {
      // 后续片必须覆盖同样长的区间，底层只接收一个长度。
      ceph_assert(size == ptr.length());
    }
    // 适配底层可写指针签名，数据片在编码中只作为源。
    chunks[static_cast<int>(shard)] = const_cast<char*>(ptr.c_str());
  }

  // 将调用方分配的校验目标放回对应的全局编号。
  for (auto &&[shard, ptr] : out) {
    // 尚无输入给出长度时，使用输出长度确定补零空间。
    if (size == 0) {
      size = ptr.length();
    } else {
      // 确认校验缓冲区与所读数据片等长。
      ceph_assert(size == ptr.length());
    }
    // 若两张映射含有相同编号，此处以后写入的输出地址为准。
    chunks[static_cast<int>(shard)] = ptr.c_str();
  }

  char *zeros = nullptr;

  // 逐槽补齐底层接口要求的全部地址。
  for (shard_id_t i; i < k + m; ++i) {
    // 已提供的源或目标必须保留调用方的缓冲区。
    if (in.contains(i) || out.contains(i)) {
      continue;
    }

    // 只有出现空缺时才分配一片大小的临时空间并清零。
    if (zeros == nullptr) {
      zeros = (char*)malloc(size);
      memset(zeros, 0, size);
    }

    // 所有未提供的位置共用这块内存，省略的校验结果不会单独保留。
    chunks[static_cast<int>(i)] = zeros;
  }

  // 将数组在首个校验片处分开，编码结果直接写入各目标。
  isa_encode(&chunks[0], &chunks[k], size);

  // 同步计算结束后只释放一次共享临时区，输入输出仍归调用方。
  if (zeros != nullptr) {
    free(zeros);
  }

  return 0;
}

// 根据实际输入和输出推导缺片集合，并为未要求返回的缺片准备临时空间。
int ErasureCodeIsa::decode_chunks(const shard_id_set &want_to_read,
                                  shard_id_map<bufferptr> &in,
                                  shard_id_map<bufferptr> &out)
{
  unsigned int size = 0;
  // 缺片集合决定底层要重建的全部编号，未直接按请求集合裁剪。
  shard_id_set erasures_set;
  // 单独记录本函数分配的缓冲区，避免释放调用方的片。
  shard_id_set to_free;
  // 先假定全条带缺失，再用实际输入逐个消去幸存片。
  erasures_set.insert_range(shard_id_t(0), k + m);
  // 最后一槽留给底层识别的负一标记。
  int erasures[k + m + 1];
  int erasures_count = 0;
  char *data[k];
  char *coding[m];
  // 两组地址先清空，便于识别未提供存储的位置。
  memset(data, 0, sizeof(char*) * k);
  memset(coding, 0, sizeof(char*) * m);

  // 将每个输入登记为可用源。
  for (auto &&[shard, ptr] : in) {
    // 取首个非零片长作为本次重建的字节数。
    if (size == 0) {
      size = ptr.length();
    } else {
      // 后续输入必须与已确定的切片长度一致。
      ceph_assert(size == ptr.length());
    }

    // 数据片直接按全局编号索引。
    if (shard < k) {
      data[static_cast<int>(shard)] = ptr.c_str();
    } else {
      // 校验数组只包含后 m 片，编号从零开始。
      coding[static_cast<int>(shard) - k] = ptr.c_str();
    }
    // 仅登记到输入的编号才从初始缺片集合中移除。
    erasures_set.erase(shard);
  }

  // 输出缓冲区指定恢复目的地，优先于同编号的输入。
  for (auto &&[shard, ptr] : out) {
    // 尚无有效片长时从输出取长度。
    if (size == 0) {
      size = ptr.length();
    } else {
      // 输出也须容纳底层一次写入的完整切片。
      ceph_assert(size == ptr.length());
    }

    // 依数据与校验的编号边界替换对应目标地址。
    if (shard < k) {
      data[static_cast<int>(shard)] = ptr.c_str();
    } else {
      coding[static_cast<int>(shard) - k] = ptr.c_str();
    }
    // 即使输入也有同号片，明确指定的输出仍须重新计算。
    erasures_set.insert(shard);
  }

  // 逐片检查两张映射合并后是否还有空地址。
  for (int i = 0; i < k + m; i++) {
    // 取指针槽本身的地址，后面的分配直接更新对应数组。
    char **buf = i < k ? &data[i] : &coding[i - k];
    // 未提供地址的片也可能被底层写入，需要独立的临时目标。
    if (*buf == nullptr) {
      *buf = (char *)malloc(size);
      // 这里断言的是槽地址，分配结果保存在槽内。
      ceph_assert(buf != nullptr);
      // 记录临时片的全局编号，返回前按同一规则找到并释放它。
      to_free.insert(shard_id_t(i));
      /* If buffer was not provided, is not an erasure (i.e. in the out map),
       * and a data shard, then it can be assumed to be zero. This is most
       * likely due to EC shards being different sizes.
       */
      // 只有被视为可用却没有地址的数据片才补零，普通缺席片仍在缺片集合中。
      if (i < k && !erasures_set.contains(shard_id_t(i))) {
        memset(*buf, 0, size);
      }
    }
  }

  // 将集合展开为底层使用的缺片编号序列。
  for (auto && shard : erasures_set) {
    erasures[erasures_count++] = static_cast<int>(shard);
  }


  // 加入终止符，使底层计数不会读到数组未填充的部分。
  erasures[erasures_count] = -1;
  // 调用方应跳过无须重建的切片。
  ceph_assert(erasures_count > 0);
  // 先保存解码结果，失败时也必须回收临时目标。
  int r = isa_decode(erasures, data, coding, size);
  // 按分配记录逐片清理，调用方提供的输出仍可在返回后访问。
  for (auto & shard : to_free) {
    int i = static_cast<int>(shard);
    char **buf = i < k ? &data[i] : &coding[i - k];
    // 释放临时存储并清除本地槽中的悬空地址。
    free(*buf);
    *buf = nullptr;
  }
  // 清理完成后把成功或失败状态传回切片调用者。
  return r;
}

// -----------------------------------------------------------------------------

// 将异或源和唯一目标排成底层要求的顺序，并检查地址对齐。
void
ErasureCodeIsa::isa_xor(char **data, char *coding, int blocksize, int data_vectors)
{
  // 固定数组在源片上限之外只留一个目标槽。
  ceph_assert(data_vectors <= MAX_K);
  char *xor_bufs[MAX_K + 1];
  // 前面的槽按顺序放置参与异或的源片。
  for (int i = 0; i < data_vectors; i++) {
    xor_bufs[i] = data[i];
  }
  // 将写入地址放到末槽，恢复时该地址也可能属于数据片。
  xor_bufs[data_vectors] = coding;

  // If addresses are aligned to 32 bytes, then we can use xor_gen()
  // Otherwise, use byte_xor()
  bool aligned = true;
  // 连同末尾目标一起检查，片长对齐并不能保证切片起址对齐。
  for (int i = 0; i <= data_vectors; i++) {
    // 任一地址不符合要求就停止检查并改用逐字节实现。
    if (!is_aligned(xor_bufs[i], EC_ISA_ADDRESS_ALIGNMENT)) {
      aligned = false;
      break;
    }
  }

  // 所有地址都对齐时，库函数的向量数还要计入输出。
  if (aligned) {
    xor_gen(data_vectors + 1, blocksize, (void**) xor_bufs);
  }
  else {
    // 回退函数仅接收源片数，以该数作为目标下标。
    byte_xor(data_vectors, blocksize, xor_bufs);
  }
}

// 对不满足地址对齐要求的缓冲区逐字节异或。
void
ErasureCodeIsa::byte_xor(int data_vects, int blocksize, char **array)
{
  // 每轮只计算各片的同一字节位置。
  for (int i = 0; i < blocksize; i++) {
    // 从首片取初值，避免把输出缓冲区旧内容额外算入。
    char parity = array[0][i];
    // 累加其余源片，读完当前位置后才写目标，允许原地更新。
    for (int j = 1; j < data_vects; j++ ) {
      parity ^= array[j][i];
    }
    array[data_vects][i] = parity;
  }
}

// -----------------------------------------------------------------------------

// 在单校验异或与多校验矩阵编码之间选择。
void
ErasureCodeIsaDefault::isa_encode(char **data,
                                  char **coding,
                                  int blocksize)
{
  // 只有一个校验片时两种技术都直接使用数据片异或。
  if (m == 1) {
    isa_xor(data, coding[0], blocksize, k);
  } else {
    // 多校验时使用已展开的各校验行，一次写出全部校验片。
    ec_encode_data(blocksize, k, m, encode_tbls,
                   (unsigned char**) data, (unsigned char**) coding);
  }
}

// -----------------------------------------------------------------------------

// 按全局编号判断候选片是否应排除在恢复源之外。
bool
ErasureCodeIsaDefault::erasure_contains(int *erasures, int i)
{
  // 遇到结束标记即停止，后续数组内容不属于缺片列表。
  for (int l = 0; erasures[l] != -1; l++) {
    // 找到任一匹配项就能确认该片缺失。
    if (erasures[l] == i)
      return true;
  }
  // 完整扫描仍未命中时可将此片作为幸存源。
  return false;
}

// -----------------------------------------------------------------------------

// 计算同一数据区间的新旧差量，供后续更新已有校验。
void
ErasureCodeIsaDefault::encode_delta(const bufferptr &old_data,
                                  const bufferptr &new_data,
                                  bufferptr *delta_maybe_in_place)
{
  // 两个源分别是改写前和改写后的数据。
  constexpr int NUM_DATA_VECTORS = 2;
  char * data[NUM_DATA_VECTORS];
  data[0] = const_cast<char*>(old_data.c_str());
  data[1] = const_cast<char*>(new_data.c_str());
  // 输出可复用调用方已有的存储。
  char * coding = delta_maybe_in_place->c_str();

  // 按目标字节数异或，调用方需保证两份输入都覆盖这个区间。
  isa_xor(data, coding, delta_maybe_in_place->length(), NUM_DATA_VECTORS);
}

// -----------------------------------------------------------------------------

// 逐个把数据片变化量叠加到需要更新的校验片中。
void
ErasureCodeIsaDefault::apply_delta(const shard_id_map<bufferptr> &in,
                                        shard_id_map<bufferptr> &out)
{
  // 调用方须提供非空差量映射，首片确定本轮更新长度。
  auto first = in.begin();
  const unsigned blocksize = first->second.length();

  // 每个输入数据片对应生成矩阵的一列。
  for (auto const& [datashard, databuf] : in) {
    // 跳过校验编号，避免把校验内容当作数据变化量。
    if (datashard >= k) {
      continue;
    }
    // 同一差量需分别作用到每个给出的校验行。
    for (auto const& [codingshard, codingbuf] : out) {
      // 输出中的数据片无需再做校验更新。
      if (codingshard < k) {
        continue;
      }
      // 更新会读取并覆盖原校验，长度必须与差量一致。
      ceph_assert(codingbuf.length() == blocksize);
      // 单校验的贡献就是差量本身，可与旧校验直接异或。
      if (m == 1) {
        constexpr int NUM_DATA_VECTORS = 2;
        char * data[NUM_DATA_VECTORS];
        data[0] = const_cast<char*>(databuf.c_str());
        // 将当前校验同时作为第二个输入和输出，保留先前各轮的贡献。
        data[1] = codingbuf.c_str();
        char * coding = codingbuf.c_str();
        // 本轮写回的校验值是下一轮累加的起点。
        isa_xor(data, coding, blocksize, NUM_DATA_VECTORS);
      } else {
        // 多校验时每个数据片对不同行的贡献由对应系数决定。
        unsigned char* data = reinterpret_cast<unsigned char*>(const_cast<char*>(databuf.c_str()));
        unsigned char* coding = reinterpret_cast<unsigned char*>(codingbuf.c_str());
        // We always update one parity at a time, so specify 1 row, and a pointer to the
        // correct row in encode_tbls for this particular parity
        // 每次只更新一行，按校验编号减去 k 选行，每行含 k 个三十二字节的展开系数。
        ec_encode_data_update(blocksize, k, 1, static_cast<int>(datashard),
                              encode_tbls + (32 * k * (static_cast<int>(codingshard) - k)),
                              data, &coding);
      }
    }
  }
}


// -----------------------------------------------------------------------------

// 按缺片组合选择异或或矩阵恢复，把结果直接写入缺片缓冲区。
int
ErasureCodeIsaDefault::isa_decode(int *erasures,
                                  char **data,
                                  char **coding,
                                  int blocksize)
{
  int nerrs = 0;
  int i, r, s;

  // 通用解码需要恰好 k 个幸存源，输出至多为 m 个缺片。
  unsigned char *recover_source[k];
  unsigned char *recover_target[m];
  // 异或路径额外保留末槽作为唯一的写入目标。
  char *recover_buf[k+1];

  // count the errors
  // 遍历至负一为止，数据缺片和校验缺片都占用恢复额度。
  for (int l = 0; erasures[l] != -1; l++) {
    nerrs++;
  }

  // 缺片超过校验片数就凑不齐 k 个源，在填充目标数组前失败。
  if (nerrs > m)
    return -1;

  // -----------------------------------
  // Assign source and target buffers.
  // -----------------------------------
  // 单校验可直接异或，多校验时仅范德蒙矩阵的单个数据片或首校验片缺失适用。
  if ((m == 1) || 
      ((matrixtype == kVandermonde) && (nerrs == 1) && (erasures[0] < (k + 1)))) {
    // We need a single buffer to use the xor_gen() optimisation.
    // The last index must point to the erasure, and index that contained
    // the erasure must point to the parity.
    // 只重排本地指针，原始分片内容留在调用方缓冲区。
    memset(recover_buf, 0, sizeof (recover_buf));
    // 记录是否已用首校验片替代缺失数据，防止随后覆盖末槽目标。
    bool parity_set = false;
    // 仅检查前 k 个数据片及首校验片，其他校验行不参与这条异或等式。
    for (i = 0; i < (k + 1); i++) {
      // 缺片的类型决定首校验片充当源还是目标。
      if (erasure_contains(erasures, i)) {
          // 若缺的是数据片，把首校验移入其源槽，原数据地址改作输出。
          if (i < k) {
            recover_buf[i] = coding[0];
            recover_buf[k] = data[i];
            // 标记末槽已用于接收缺失数据。
            parity_set = true;
          } else {
            // 缺的是首校验片时，直接把它留在末槽接收全部数据的异或值。
            recover_buf[i] = coding[0];
          }
      } else {
        // 幸存数据保留原槽位参与异或。
        if (i < k) {
          recover_buf[i] = data[i];
        } else {
          // 仅在末槽尚未改作数据目标时才放入校验地址。
          if (!parity_set) {
            recover_buf[i] = coding[0];
          }
        }
      }
    }
  }
  else {
    // We need source and target buffers to use ec_encode_data().
    // The erasure must be moved to the target buffer.
    // 通用路径分开收集幸存源和待恢复目标，两者都按全局编号排序。
    memset(recover_source, 0, sizeof (recover_source));
    memset(recover_target, 0, sizeof (recover_target));
    // 分别累计源数和目标数，凑齐其中一组后仍需继续寻找另一组。
    for (i = 0, s = 0, r = 0; ((r < k) || (s < nerrs)) && (i < (k + m)); i++) {
      // 非缺失片才有资格提供恢复输入。
      if (!erasure_contains(erasures, i)) {
        // 只取编号最小的 k 个幸存片，后续抽取矩阵行必须保持同一顺序。
        if (r < k) {
          // 幸存源可能来自数据区，也可能来自校验区。
          if (i < k) {
            recover_source[r] = (unsigned char*) data[i];
          } else {
            recover_source[r] = (unsigned char*) coding[i - k];
          }
          // 仅在实际选入源片后推进下一列的位置。
          r++;
        }
      } else {
        // 目标数组只为最多 m 个缺片预留空间。
        if (s < m) {
          // 分别从数据或校验数组取出缺片的写入位置。
          if (i < k) {
            recover_target[s] = (unsigned char*) data[i];
          } else {
            recover_target[s] = (unsigned char*) coding[i - k];
          }
          // 每个目标占一行，顺序要与缺片列表一致。
          s++;
        }
      }
    }
  }

  // 沿用指针分组时的判断，避免把异或布局当成矩阵输入。
  if ((m == 1) || 
      ((matrixtype == kVandermonde) && (nerrs == 1) && (erasures[0] < (k + 1)))) {
    // single parity decoding
    dout(20) << "isa_decode: reconstruct using xor_gen [" << erasures[0] << "]" << dendl;
    // 前 k 槽的异或结果写到末槽指定的缺片，完成后无需查解码缓存。
    isa_xor(recover_buf, recover_buf[k], blocksize, k);
    return 0;
  }

  // 逆矩阵和展开表均属于本次调用，缓存命中时也复制到本地使用。
  unsigned char d[k * (m + k)];
  unsigned char decode_tbls[k * (m + k)*32];
  // 将本地数组首地址交给按指针引用接收缓冲区的缓存接口。
  unsigned char *p_tbls = decode_tbls;

  // 保存各恢复源的原始行号，用来从生成矩阵抽取方阵。
  int decode_index[k];

  // ---------------------------------------------
  // Construct cache signature including k,m parameters
  //
  // CRITICAL: The decoding table size depends on both (k,m) and the erasure
  // pattern. The cache key MUST include k,m to prevent collisions where
  // different (k,m) configurations with similar erasure patterns would
  // retrieve incorrectly-sized cached buffers, causing buffer overflows
  // or data corruption.
  //
  // Signature format: "k<k>m<m>a<avail_chunks>e<erased_chunks>"
  // Example: "k3m2a+0+2+3e-1-4" means k=3, m=2, available chunks 0,2,3,
  //          and erased chunks 1,4
  // ---------------------------------------------
  // 两种矩阵有独立索引，签名内还需区分分片规模和恢复组合。
  char sig_buf[512];
  // 先写入维度前缀，后续偏移按已格式化的字符数累计。
  int offset = snprintf(sig_buf, sizeof(sig_buf), "k%dm%da", k, m);

  // ---------------------------------------------
  // Add available chunk indices to signature
  // ---------------------------------------------
  // 重走选源次序，签名只记录实际参与运算的 k 个源。
  for (i = 0, r = 0; i < k; i++, r++) {
    // 跳过缺片，保证行号与恢复源数组中的位置一一对应。
    while (erasure_contains(erasures, r))
      r++;

    // 缓存未命中时按这个行号取系数。
    decode_index[i] = r;

    // 每个源编号都带分隔符，避免多位编号拼接产生歧义。
    offset += snprintf(sig_buf + offset, sizeof(sig_buf) - offset, "+%d", r);
    // 格式化返回所需长度，达到容量表示发生截断，不能用残缺键查表。
    if (offset >= (int)sizeof(sig_buf)) {
      dout(0) << "isa_decode: signature buffer overflow" << dendl;
      return -1;
    }
  }

  // ---------------------------------------------
  // Add erased chunk indices to signature
  // ---------------------------------------------
  // 用独立标记分隔输入行号与目标行号。
  offset += snprintf(sig_buf + offset, sizeof(sig_buf) - offset, "e");
  // 按缺片列表顺序编码输出行，同一批源可以对应不同恢复目标。
  for (int p = 0; p < nerrs; p++) {
    offset += snprintf(sig_buf + offset, sizeof(sig_buf) - offset, "-%d", erasures[p]);
    // 目标序列被截断也直接失败，不写入解码缓存。
    if (offset >= (int)sizeof(sig_buf)) {
      dout(0) << "isa_decode: signature buffer overflow" << dendl;
      return -1;
    }
  }

  // 将完整签名作为本次查找和可能写回时的同一个键。
  std::string erasure_signature(sig_buf);

  // ---------------------------------------------
  // Try to get an already computed matrix
  // ---------------------------------------------
  // 命中时本地表已经填好，只有未命中才需现场求逆。
  if (!tcache.getDecodingTableFromCache(erasure_signature, p_tbls, matrixtype, k, m)) {
    int j;
    // 临时矩阵分别存放幸存行组成的方阵和各目标的恢复系数。
    unsigned char b[k * (m + k)];
    unsigned char c[k * (m + k)];

    // 每行对应一个已选源，不能按数据和校验重新排序。
    for (i = 0; i < k; i++) {
      // 用源的全局编号定位完整生成矩阵中的那一行。
      r = decode_index[i];
      // 逐列复制该片相对于原始 k 个数据片的系数。
      for (j = 0; j < k; j++)
        b[k * i + j] = encode_coeff[k * r + j];
    }
    // ---------------------------------------------
    // Compute inverted matrix
    // ---------------------------------------------

    // --------------------------------------------------------
    // Remark: this may fail for certain Vandermonde matrices !
    // There is an advanced way trying to use different
    // source chunks to get an invertible matrix, however
    // there are also (k,m) combinations which cannot be
    // inverted when m chunks are lost and this optimizations
    // does not help. Therefor we keep the code simpler.
    // --------------------------------------------------------
    // 所选方阵不可逆就返回失败，这里不会更换幸存片组合重试。
    if (gf_invert_matrix(b, d, k) < 0) {
      dout(0) << "isa_decode: bad matrix" << dendl;
      return -1;
    }

    // 依次计算每个目标片相对于这 k 个幸存片的线性组合。
    for (int p = 0; p < nerrs; p++) {
      // 数据片可直接取逆矩阵中对应原数据编号的行。
      if (erasures[p] < k) {
        // decoding matrix elements for data chunks
        // 将整行放到该缺片在输出数组中的位置。
        for (j = 0; j < k; j++) {
          c[k * p + j] = d[k * erasures[p] + j];
        }
      } else {
        // decoding matrix element for coding chunks
        // 校验片需要用原校验行乘逆矩阵，每轮求一个幸存源的权重。
        for (i = 0; i < k; i++) {
          // 每个输出系数都从有限域加法的零元开始累计。
          int s = 0;
          // 沿原始数据维度做有限域乘法，以异或累加各项。
          for (j = 0; j < k; j++)
            s ^= gf_mul(d[j * k + i],
                        encode_coeff[k * erasures[p] + j]);

          // 将合成权重写入第 p 个目标行的第 i 列。
          c[k * p + i] = s;
        }
      }
    }

    // ---------------------------------------------
    // Initialize Decoding Table
    // ---------------------------------------------
    // 只展开实际缺片对应的行，每个系数生成三十二字节的乘法表。
    ec_init_tables(k, nerrs, c, decode_tbls);
    // 缓存复制本次工作区，后续相同恢复组合可跳过求逆。
    tcache.putDecodingTableToCache(erasure_signature, p_tbls, matrixtype, k, m);
  }
  // Recover data sources
  // 两条查表路径在此汇合，用恢复系数一次写出所有缺片。
  ec_encode_data(blocksize,
                 k, nerrs, decode_tbls, recover_source, recover_target);


  // 成功只表示内存中的目标已填好，恢复写入由上层继续推进。
  return 0;
}

// -----------------------------------------------------------------------------

// 返回计算单片填充长度所用的三十二字节粒度。
unsigned
ErasureCodeIsaDefault::get_alignment() const
{
  return EC_ISA_ADDRESS_ALIGNMENT;
}

// -----------------------------------------------------------------------------

// 校验通用布局及分片数量，必要时切换到柯西矩阵。
int ErasureCodeIsaDefault::parse(ErasureCodeProfile &profile,
                                 ostream *ss)
{
  // 基类先解析逻辑片与实际分片之间的映射。
  int err = ErasureCode::parse(profile, ss);
  // 将数据片数解析为整数，并保留此前的配置错误。
  err |= to_int("k", profile, &k, DEFAULT_K, ss);
  // 独立解析校验片数，缺省时使用工厂同一默认值。
  err |= to_int("m", profile, &m, DEFAULT_M, ss);
  // 要求至少两个数据片、一个校验片，且总数能用分片编号类型表示。
  err |= sanity_check_k_m(k, m, ss);

  // 两种矩阵都要检查校验片上限。
  if (m > MAX_M) {
    *ss << "isa: m=" << m << " should be less/equal than " << MAX_M
    << " : revert to m=" << MAX_M << std::endl;
    // 虽将成员压到上限，仍返回参数错误，不会用截断值继续建表。
    m = MAX_M;
    err = -EINVAL;
  }

  // 只有初选范德蒙矩阵才进入这里的数据片上限和矩阵回退检查。
  if (matrixtype == kVandermonde) {
    // these are verified safe values evaluated using the
    // benchmarktool and 10*(combinatoric for maximum loss) random
    // full erasures
    // 超出上限时先记录错误，随后即使切换矩阵也不会清除此错误。
    if (k > MAX_K) {
      *ss << "Vandermonde: k=" << k
        << " should be less/equal than " << MAX_K
        << " : revert to k=" << MAX_K << std::endl;
      // 调整内部值用于后续检查，本次初始化仍失败。
      k = MAX_K;
      err = -EINVAL;
    }

    // 校验片超过四个时改用柯西矩阵，切换本身不新增错误。
    if (m > 4) {
      *ss << "Vandermonde: m=" << m
        << " should be less than 5 to guarantee an MDS codec:"
        << " switching to Cauchy technique" << std::endl;
      // 同时修改实际矩阵类型和配置，使后续查表与保存的配置一致。
      matrixtype = kCauchy;
      profile["technique"] = "cauchy"sv;
    }
    // 四个校验片还有单独的数据片数量限制。
    switch (m) {
    case 4:
      // 恰好二十一个数据片仍保留范德蒙矩阵，再多则回退。
      if (k > 21) {
        *ss << "Vandermonde: k=" << k
          << " should be less than 22 to guarantee an MDS"
          << " codec with m=4: switching"
          << " to Cauchy technique" << std::endl;
        // 将此组合改用的矩阵写回配置，构造时的能力位不在这里重算。
        matrixtype = kCauchy;
        profile["technique"] = "cauchy"sv;
      }
      break;
    default:
      ;
    }
  }
  // 返回累计的解析错误，矩阵切换不会使非法分片数变为有效。
  return err;
}

// -----------------------------------------------------------------------------

// 按最终矩阵类型和分片数分别取得完整系数矩阵及校验展开表。
void
ErasureCodeIsaDefault::prepare()
{
  // setup shared encoding table and coefficients
  // 先取展开表的共享槽，槽本身存在不代表已有表。
  unsigned char** p_enc_table =
    tcache.getEncodingTable(matrixtype, k, m);
  // 断言查询已返回可解引用的槽地址。
  ceph_assert(p_enc_table);

  // 解码时还需完整生成矩阵，因此系数独立于展开表缓存。
  unsigned char** p_enc_coeff =
    tcache.getEncodingCoefficient(matrixtype, k, m);
  // 确认系数槽存在后才能检查其内容。
  ceph_assert(p_enc_coeff);

  // 查询函数已释放锁，观察到空槽时先在本地生成候选矩阵。
  if (!*p_enc_coeff) {
    dout(10) << "[ cache tables ] creating coeff for k=" <<
      k << " m=" << m << dendl;
    // build encoding coefficients which need to be computed once for each (k,m)
    //
    // the coeff array is freed by ErasureCodeIsaTableCache::setEncodingCoefficient
    // or ErasureCodeIsaTableCache::~ErasureCodeIsaTableCache()
    // 每个分片占一行，每行含 k 个单字节系数。
    encode_coeff = new unsigned char[k * (m + k)];

    // 范德蒙方案生成系统形式的里德所罗门矩阵。
    if (matrixtype == kVandermonde)
      gf_gen_rs_matrix(encode_coeff, k + m, k);
    // 柯西方案按相同的行列布局生成另一组校验系数。
    if (matrixtype == kCauchy)
      gf_gen_cauchy1_matrix(encode_coeff, k + m, k);

      // either our new created coefficients are stored or if they have been
      // created in the meanwhile the locally allocated coefficients will be
      // freed by setEncodingCoefficient
    // 发布时在锁内复查，若已有共享矩阵则释放候选并改用返回地址。
    encode_coeff = tcache.setEncodingCoefficient(matrixtype, k, m, encode_coeff);
  } else {
    // 已有系数时直接借用，实例析构不释放它。
    encode_coeff = *p_enc_coeff;
  }
  // 后续展开和解码都依赖完整系数数组。
  ceph_assert(encode_coeff);

  // 即使系数已存在，也要独立判断校验展开表是否可用。
  if (!*p_enc_table) {
    dout(10) << "[ cache tables ] creating tables for k=" <<
      k << " m=" << m << dendl;
    // build encoding table which needs to be computed once for each (k,m)
    // 按完整矩阵规模预留空间，每个系数对应三十二字节。
    encode_tbls = new unsigned char[k * (m + k)*32];
    // 跳过前 k 行单位矩阵，仅将后 m 行校验系数展开。
    ec_init_tables(k, m, &encode_coeff[k * k], encode_tbls);

    // either our new created table is stored or if it has been
    // created in the meanwhile the locally allocated table will be
    // freed by setEncodingTable
    // 由缓存接管候选表，返回的地址可能是另一实例先发布的表。
    encode_tbls = tcache.setEncodingTable(matrixtype, k, m, encode_tbls);
  } else {
    // 直接借用已发布的展开表，无须再次初始化。
    encode_tbls = *p_enc_table;
  }
  // 确保实例已有可供多校验编码使用的表。
  ceph_assert(encode_tbls);

  // 按当前维度估算满容量时的表字节数，同类矩阵的实际缓存可混合多种维度。
  unsigned memory_lru_cache =
    k * (m + k) * 32 * tcache.decoding_tables_lru_length;

  dout(10) << "[ cache memory ] = " << memory_lru_cache << " bytes" <<
    " [ matrix ] = " <<
    ((matrixtype == kVandermonde) ? "Vandermonde" : "Cauchy") << dendl;

  // 到达这里时矩阵类型必须属于上述两种生成算法之一。
  ceph_assert((matrixtype == kVandermonde) || (matrixtype == kCauchy));

}
// -----------------------------------------------------------------------------
