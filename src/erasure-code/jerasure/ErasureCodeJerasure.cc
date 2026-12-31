// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph distributed storage system
 *
 * Copyright (C) 2013,2014 Cloudwatt <libre.licensing@cloudwatt.com>
 * Copyright (C) 2014 Red Hat <contact@redhat.com>
 *
 * Author: Loic Dachary <loic@dachary.org>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 * 
 */

#include "common/debug.h"
#include "ErasureCodeJerasure.h"


extern "C" {
#include "jerasure.h"
#include "reed_sol.h"
#include "galois.h"
#include "cauchy.h"
#include "liberation.h"
}

// 各算法按最多 16 字节的向量宽度检查分片对齐。
#define LARGEST_VECTOR_WORDSIZE 16

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix _prefix(_dout)

using std::ostream;
using std::map;
using std::set;

using ceph::bufferlist;
using ceph::ErasureCodeProfile;

// 所有实例共用这把锁，注册表解锁后并发创建的编码器仍会串行准备矩阵。
ceph::mutex ErasureCodeJerasure::jerasure_init_mutex =
  ceph::make_mutex("ErasureCodeJerasure::jerasure_init_mutex");


static ostream& _prefix(std::ostream* _dout)
{
  return *_dout << "ErasureCodeJerasure: ";
}


// 工厂选定算法后先校验布局，再建立可跨多次读写复用的编码表。
int ErasureCodeJerasure::init(ErasureCodeProfile& profile, ostream *ss)
{
  int err = 0;
  dout(10) << "technique=" << technique << dendl;
  // 即使调用方省略了算法名，也把实际选择写回配置供注册表比对。
  profile["technique"] = technique;
  // 虚调用让具体算法在通用分片约束之外检查字宽和包长。
  err |= parse(profile, ss);
  // 参数不合法时直接交回错误，避免拿无效尺寸构造矩阵。
  if (err)
    return err;
  // 只有解析成功才进入具体算法的加锁初始化。
  prepare();
  // 最后由基类处理放置规则并保存配置，这一步失败仍由工厂销毁实例。
  return ErasureCode::init(profile, ss);
}

// 解析各算法共用的分片数量、字宽和位置映射，累积各项转换错误。
int ErasureCodeJerasure::parse(ErasureCodeProfile &profile,
			       ostream *ss)
{
  // 基类按先数据后校验的顺序收集映射中的实际位置。
  int err = ErasureCode::parse(profile, ss);
  // 缺省值来自具体算法的构造函数，依次读取数据片数、校验片数和字宽。
  err |= to_int("k", profile, &k, DEFAULT_K, ss);
  err |= to_int("m", profile, &m, DEFAULT_M, ss);
  err |= to_int("w", profile, &w, DEFAULT_W, ss);
  // 非空映射必须覆盖全部分片，这里只核对总长度。
  if (chunk_mapping.size() > 0 && (int)chunk_mapping.size() != k + m) {
    *ss << "mapping " << profile.find("mapping")->second
	<< " maps " << chunk_mapping.size() << " chunks instead of"
	<< " the expected " << k + m << " and will be ignored" << std::endl;
    // 清空不匹配的映射并判定初始化失败，不能按默认顺序继续编码。
    chunk_mapping.clear();
    err = -EINVAL;
  }
  // 基类要求至少两片数据和一片校验，且总数不能超过分片编号类型的上限。
  err |= sanity_check_k_m(k, m, ss);
  return err;
}

// 把条带的数据字节数换算成每个数据片和校验片需要的相同字节数。
unsigned int ErasureCodeJerasure::get_chunk_size(unsigned int stripe_width) const
{
  // 算法给出的对齐单位随模式变化，必须和下面的取整顺序配套。
  unsigned alignment = get_alignment();
  // 逐片模式先平分数据，余下的字节要求每片容量向上取整。
  if (per_chunk_alignment) {
    unsigned chunk_size = stripe_width / k;
    if (stripe_width % k)
      chunk_size++;
    dout(20) << "get_chunk_size: chunk_size " << chunk_size
	     << " must be modulo " << alignment << dendl; 
    // 即便之后会补齐，也要求当前片长已经容得下一个对齐单位。
    ceph_assert(alignment <= chunk_size);
    unsigned modulo = chunk_size % alignment;
    // 仅在片尾不足一个单位时填到下一边界，已对齐时不额外扩容。
    if (modulo) {
      dout(10) << "get_chunk_size: " << chunk_size
	       << " padded to " << chunk_size + alignment - modulo << dendl;
      chunk_size += alignment - modulo;
    }
    return chunk_size;
  } else {
    // 整条带模式先补足条带尾部，再把补齐后的数据均分到 k 片。
    unsigned tail = stripe_width % alignment;
    unsigned padded_length = stripe_width + (tail ? (alignment - tail) : 0);
    // 整条带对齐量必须保证整除，防止整数除法丢掉尾部字节。
    ceph_assert(padded_length % k == 0);
    return padded_length / k;
  }
}

// 兼容接口由基类预备全部分片，编码结束后再由基类删去未请求的结果。
[[deprecated]]
int ErasureCodeJerasure::encode_chunks(const set<int> &want_to_encode,
				       map<int, bufferlist> *encoded)
{
  char *chunks[k + m];
  // 依编号取出连续内存，前 k 个地址放数据，后 m 个地址接收校验。
  for (int i = 0; i < k + m; i++)
    chunks[i] = (*encoded)[i].c_str();
  // 用第零片的字节数处理每一片，底层编码调用没有状态返回值。
  jerasure_encode(&chunks[0], &chunks[k], (*encoded)[0].length());
  return 0;
}

// 把当前切片的输入和输出拼成 Jerasure 要求的完整指针数组。
int ErasureCodeJerasure::encode_chunks(const shard_id_map<bufferptr> &in,
                                       shard_id_map<bufferptr> &out)
{
  char *chunks[k + m]; //TODO don't use variable length arrays
  // 先清空所有槽位，零长度初值表示尚未取得非零的切片字节数。
  memset(chunks, 0, sizeof(char*) * (k + m));
  uint64_t size = 0;

  // 输入按分片号落位，遇到首个非零长度后要求后续分片等长。
  for (auto &&[shard, ptr] : in) {
    if (size == 0) {
      size = ptr.length();
    } else {
      ceph_assert(size == ptr.length());
    }
    // 底层接口接收可写指针，这里借用输入存储作为编码源。
    chunks[static_cast<int>(shard)] = const_cast<char*>(ptr.c_str());
  }

  // 输出沿用输入确定的长度，两者都提供同一编号时以输出地址为准。
  for (auto &&[shard, ptr] : out) {
    if (size == 0) {
      size = ptr.length();
    } else {
      ceph_assert(size == ptr.length());
    }
    // 校验结果直接写回调用方提供的缓冲区。
    chunks[static_cast<int>(shard)] = ptr.c_str();
  }

  char *zeros = nullptr;

  // 遍历完整编号空间，只为输入和输出都未提供的槽位补地址。
  for (shard_id_t i; i < k + m; ++i) {
    if (in.contains(i) || out.contains(i)) continue;

    // 第一次遇到空槽才分配一片零数据，后续空槽共享该地址。
    if (zeros == nullptr) {
      zeros = (char*)malloc(size);
      memset(zeros, 0, size);
    }

    // 省略的数据片按零参与编码，省略的校验片没有独立的结果存储。
    chunks[static_cast<int>(i)] = zeros;
  }

  // 以 k 为界拆出两组地址，同步计算本段校验数据。
  jerasure_encode(&chunks[0], &chunks[k], size);

  // 编码返回后只归还临时零块，调用方继续持有各输出切片。
  if (zeros != nullptr) free(zeros);

  return 0;
}

// 兼容解码路径从输入键集推导全部缺片，基类已为每个编号准备好存储。
[[deprecated]]
int ErasureCodeJerasure::decode_chunks(const set<int> &want_to_read,
				       const map<int, bufferlist> &chunks,
				       map<int, bufferlist> *decoded)
{
  // 至少要有一个可读分片，首片长度决定本次重建的字节数。
  unsigned blocksize = (*chunks.begin()).second.length();
  // 额外留一个整数作为缺片序列的结束标记。
  int erasures[k + m + 1];
  int erasures_count = 0;
  char *data[k];
  char *coding[m];
  // 逐个检查数据片和校验片，缺失编号仍使用统一的分片编号。
  for (int i =  0; i < k + m; i++) {
    if (chunks.find(i) == chunks.end()) {
      erasures[erasures_count] = i;
      erasures_count++;
    }
    // 已有数据和待重建空间都从基类整理好的 decoded 取出。
    if (i < k) {
      data[i] = (*decoded)[i].c_str();
    } else {
      // 校验指针数组从零开始，需扣除前面的 k 个数据片。
      coding[i - k] = (*decoded)[i].c_str();
    }
  }
  // 底层按负一终止扫描，即使只缺一片也要写入哨兵。
  erasures[erasures_count] = -1;

  // 目标全在输入中时基类已直接返回，走到这里应至少缺一片。
  ceph_assert(erasures_count > 0);
  // 原样返回底层解码状态，由上层决定能否使用重建结果。
  return jerasure_decode(erasures, data, coding, blocksize);
}

// 按当前切片实际提供的输入和输出确定缺片，目标集合本身不决定哪些地址可读。
int ErasureCodeJerasure::decode_chunks(const shard_id_set &want_to_read,
                                  shard_id_map<bufferptr> &in,
                                  shard_id_map<bufferptr> &out)
{
  unsigned int size = 0;
  // 缺片集合描述要重建的编号，释放集合只记录本函数分配的空间。
  shard_id_set erasures_set;
  shard_id_set to_free;
  // 先假定全部缺失，逐片登记输入后才知道哪些编号可用。
  erasures_set.insert_range(shard_id_t(0), k + m);
  int erasures[k + m + 1];
  int erasures_count = 0;
  char *data[k];
  char *coding[m];
  // 空指针标识尚无存储的位置，后面还要为未请求的缺片分配工作空间。
  memset(data, 0, sizeof(char*) * k);
  memset(coding, 0, sizeof(char*) * m);

  // 以输入确定切片字节数，按编号分界填入数据和校验两组地址。
  for (auto &&[shard, ptr] : in) {
    if (size == 0) size = ptr.length();
    else ceph_assert(size == ptr.length());
    if (shard < k) {
      data[static_cast<int>(shard)] = const_cast<char*>(ptr.c_str());
    } else {
      coding[static_cast<int>(shard) - k] = const_cast<char*>(ptr.c_str());
    }
    // 有输入的分片可以参与重建，先从缺片集合移除。
    erasures_set.erase(shard);
  }

  // 输出缓冲区也必须等长，按相同规则定位底层写入地址。
  for (auto &&[shard, ptr] : out) {
    if (size == 0) size = ptr.length();
    else ceph_assert(size == ptr.length());
    if (shard < k) {
      data[static_cast<int>(shard)] = const_cast<char*>(ptr.c_str());
    } else {
      coding[static_cast<int>(shard) - k] = const_cast<char*>(ptr.c_str());
    }
    // 即使输入也含该编号，输出地址已覆盖原地址，必须按缺片重建。
    erasures_set.insert(shard);
  }

  // 底层会处理全部缺片，连调用方不保留的结果也需要独立可写空间。
  for (int i = 0; i < k + m; i++) {
    char **buf = i < k ? &data[i] : &coding[i - k];
    // 已经借到输入或输出地址的槽位不再分配。
    if (*buf == nullptr) {
      *buf = (char *)malloc(size);
      // 记下临时地址对应的编号，解码结束后按相同下标规则释放。
      to_free.insert(shard_id_t(i));
      /* If we are inventing a buffer for non-erasure shard, its zeros! */
      // 仅当数据片被当作已知输入却没有地址时才补零，缺片留给解码器写入。
      if (i < k && !erasures_set.contains(shard_id_t(i))) {
        memset(*buf, 0, size);
      }
    }
  }

  // 将最终缺片集合展开为库接口使用的整数编号序列。
  for (auto && shard : erasures_set) {
    erasures[erasures_count++] = static_cast<int>(shard);
  }
  // 负一结束列表，调用方应已排除无需恢复任何分片的情况。
  erasures[erasures_count] = -1;
  ceph_assert(erasures_count > 0);

  // 先保存解码状态，失败也要走完临时缓冲区清理。
  int r = jerasure_decode(erasures, data, coding, size);
  // 只回收本次补配的地址，输入和请求的输出仍归调用方。
  for (auto & shard : to_free) {
    int i = static_cast<int>(shard);
    char **buf = i < k ? &data[i] : &coding[i - k];
    free(*buf);
    *buf = nullptr;
  }
  // 清理后把成功或失败状态交还切片遍历者。
  return r;
}

// 计算同一区间新旧数据的异或差量，允许直接覆盖旧数据。
void ErasureCodeJerasure::encode_delta(const bufferptr &old_data,
                                       const bufferptr &new_data,
                                       bufferptr *delta_maybe_in_place)
{
  // 仅在目标不是旧数据对象时复制旧值，调用方需提供足够长的源区间。
  if (&old_data != delta_maybe_in_place) {
    memcpy(delta_maybe_in_place->c_str(), old_data.c_str(), delta_maybe_in_place->length());
  }
  char *new_data_p = const_cast<char*>(new_data.c_str());
  char *delta_p = delta_maybe_in_place->c_str();
  // 按目标字节数把新值异或进旧值，结果供校验片增量更新。
  galois_region_xor(new_data_p, delta_p, delta_maybe_in_place->length());
}

// 用有限的素数表检查算法允许的参数，表外的素数也返回假。
bool ErasureCodeJerasure::is_prime(int value)
{
  int prime55[] = {
    2,3,5,7,11,13,17,19,23,29,31,37,41,43,47,53,59,61,67,71,
    73,79,83,89,97,101,103,107,109,113,127,131,137,139,149,
    151,157,163,167,173,179,
    181,191,193,197,199,211,223,227,229,233,239,241,251,257
  };
  int i;
  // 在截至 257 的表中逐项匹配，命中即可结束。
  for (i = 0; i < 55; i++)
    if (value == prime55[i])
      return true;
  return false;
}

// 将各数据片的差量按编码矩阵系数累加到已有校验内容。
void ErasureCodeJerasure::matrix_apply_delta(const shard_id_map<bufferptr> &in,
                                             shard_id_map<bufferptr> &out,
                                             int k, int w, int *matrix)
{
  // 输入必须非空，本轮所有差量共用首个缓冲区的字节数。
  auto first = in.begin();
  const unsigned blocksize = first->second.length();

  // 逐个取出改动的数据片，跳过输入中属于校验区的编号。
  for (auto const& [datashard, databuf] : in) {
    if (datashard >= k) {
      continue;
    }
    // 每个差量都要作用到指定的所有校验片，数据输出不参与累加。
    for (auto const& [codingshard, codingbuf] : out) {
      if (codingshard < k) {
        continue;
      }
      // 校验目标必须覆盖同一段字节，更新会直接改动其原有内容。
      ceph_assert(codingbuf.length() == blocksize);
      char* input_data = const_cast<char*>(databuf.c_str());
      char* output_data = const_cast<char*>(codingbuf.c_str());
      // 第一行系数全为一，首个校验片只需异或当前差量。
      if (static_cast<int>(codingshard) == k) {
        galois_region_xor(input_data, output_data, blocksize);
      } else {
        // 其余行按校验编号减 k 选行、数据编号选列，字宽决定乘法函数。
        switch (w) {
          // We always update one parity at a time, so specify the correct row
          // in the matrix for this particular parity
          case 8:
            // 末参一要求把乘积累加到旧校验，保留其他数据片已贡献的变化。
            galois_w08_region_multiply(
                input_data,
                matrix[static_cast<int>(datashard) + (k * (static_cast<int>(codingshard) - k))],
                blocksize, output_data, 1);
            break;
          case 16:
            // 以 16 位域元素做乘加，传入的区间长度仍以字节计。
            galois_w16_region_multiply(
                input_data,
                matrix[static_cast<int>(datashard) + (k * (static_cast<int>(codingshard) - k))],
                blocksize, output_data, 1);
            break;
          case 32:
            // 以 32 位域元素更新同一矩阵位置对应的校验区间。
            galois_w32_region_multiply(
                input_data,
                matrix[static_cast<int>(datashard) + (k * (static_cast<int>(codingshard) - k))],
                blocksize, output_data, 1);
            break;
        }
      }
    }
  }
}

// 从简单调度表中提取一对源片和目标片在当前包组内的差量操作。
void ErasureCodeJerasure::do_scheduled_ops(char **ptrs, int **operations, int packetsize, int s, int d)
{
  char *sptr;
  char *dptr;
  int op;

  // 操作首列为负时结束，表中还包含其他分片对的操作。
  for (op = 0; operations[op][0] >= 0; op++) {
    // 只执行源编号和目标编号都匹配的项，避免重复引入其他片的贡献。
    if (operations[op][0] == s && operations[op][2] == d) {
      // 第二列和第四列是组内包号，乘包长才能得到两端的字节偏移。
      sptr = ptrs[0] + operations[op][1]*packetsize;
      dptr = ptrs[1] + operations[op][3]*packetsize;
      // 目标已经含旧校验，每条命中操作都用异或累加一个包。
      galois_region_xor(sptr, dptr, packetsize);
    }
  }
}

// 按位矩阵展开的简单调度表，把数据变化逐组并入校验片。
void ErasureCodeJerasure::schedule_apply_delta(const shard_id_map<bufferptr> &in,
                                               shard_id_map<bufferptr> &out,
                                               int k, int w, int packetsize,
                                               int ** simple_schedule)
{
  // 调用方至少提供一个输入，首片字节数作为遍历终点。
  auto first = in.begin();
  unsigned int blocksize = first->second.length();

  // 只选数据区的差量作为源，校验片不能反过来当作变化量。
  for (auto const& [datashard, databuf] : in) {
    if (datashard >= k) {
      continue;
    }
    // 对每个源只更新输出中的校验片，跳过数据区编号。
    for (auto const& [codingshard, codingbuf] : out) {
      if (codingshard < k) {
        continue;
      }
      // 两端区间必须等长，每对分片从各自缓冲区起点重新开始。
      ceph_assert(codingbuf.length() == blocksize);
      char * ptr_copy[2];
      ptr_copy[0] = const_cast<char*>(databuf.c_str());
      ptr_copy[1] = codingbuf.c_str();
      unsigned int done;
      // 每组含 w 个包，调用方须按整组提供数据，这里没有短尾处理。
      for (done = 0; done < blocksize; done += (packetsize*w)) {
        // 用原分片编号筛选操作，地址数组只装当前这一对分片。
        do_scheduled_ops(ptr_copy, simple_schedule, packetsize,
                         static_cast<int>(datashard), static_cast<int>(codingshard));
        // 两端同步跨过本组，下一组继续使用相同的组内包号。
        ptr_copy[0] += (packetsize*w);
        ptr_copy[1] += (packetsize*w);
      }
    }
  }
}

//
// ErasureCodeJerasureReedSolomonVandermonde
//
// 用实例预先生成的范德蒙德矩阵一次生成 m 个校验片。
void ErasureCodeJerasureReedSolomonVandermonde::jerasure_encode(char **data,
                                                                char **coding,
                                                                int blocksize)
{
  // 所有地址指向同样长的区间，底层按每片 blocksize 字节写入。
  jerasure_matrix_encode(k, m, w, matrix, data, coding, blocksize);
}

// 用与编码相同的矩阵在缺片地址上恢复数据或校验。
int ErasureCodeJerasureReedSolomonVandermonde::jerasure_decode(int *erasures,
                                                                char **data,
                                                                char **coding,
                                                                int blocksize)
{
  // 矩阵后的参数一表示首行全为一，允许使用首校验片的异或关系。
  return jerasure_matrix_decode(k, m, w, matrix, 1,
                                erasures, data, coding, blocksize);
}

// 增量写沿用全量编码系数，只更新输出中列出的校验片。
void ErasureCodeJerasureReedSolomonVandermonde::apply_delta(const shard_id_map<bufferptr> &in,
                                                            shard_id_map<bufferptr> &out)
{
  // 把本实例的列数、字宽和矩阵交给通用乘加循环。
  matrix_apply_delta(in, out, k, w, matrix);
}

// 按配置返回范德蒙德编码的单片或整条带对齐字节数。
unsigned ErasureCodeJerasureReedSolomonVandermonde::get_alignment() const
{
  // 逐片模式直接按字宽乘向量宽度计算，不再乘数据片数。
  if (per_chunk_alignment) {
    return w * LARGEST_VECTOR_WORDSIZE;
  } else {
    // 整条带先按每片 w 个整数估算，不能满足向量对齐时改用向量宽度。
    unsigned alignment = k*w*sizeof(int);
    if ( ((w*sizeof(int))%LARGEST_VECTOR_WORDSIZE) )
      alignment = k*w*LARGEST_VECTOR_WORDSIZE;
    return alignment;
  }
}

// 校验矩阵运算支持的字宽，并读取决定条带补齐方式的开关。
int ErasureCodeJerasureReedSolomonVandermonde::parse(ErasureCodeProfile &profile,
						     ostream *ss)
{
  int err = 0;
  // 先取得通用参数，保留映射或片数错误。
  err |= ErasureCodeJerasure::parse(profile, ss);
  // 区间乘法只实现三种字宽，其他值直接使初始化失败。
  if (w != 8 && w != 16 && w != 32) {
    *ss << "ReedSolomonVandermonde: w=" << w
	<< " must be one of {8, 16, 32} : revert to " << DEFAULT_W << std::endl;
    err = -EINVAL;
  }
  // 省略此项时沿用整条带对齐，保持已有布局的片长计算方式。
  err |= to_bool("jerasure-per-chunk-alignment", profile,
		 &per_chunk_alignment, "false", ss);
  return err;
}

// 为本实例生成读写共用的范德蒙德校验矩阵。
void ErasureCodeJerasureReedSolomonVandermonde::prepare()
{
  // 在共享锁内调用库的矩阵构造函数，退出作用域即允许其他实例准备。
  std::lock_guard lock(jerasure_init_mutex);
  // 返回的系数表保留到实例析构，后续每次编码无需重建。
  matrix = reed_sol_vandermonde_coding_matrix(k, m, w);
}

// 
// ErasureCodeJerasureReedSolomonRAID6
//
// RAID6 全量写使用专用双校验编码入口。
void ErasureCodeJerasureReedSolomonRAID6::jerasure_encode(char **data,
                                                                char **coding,
                                                                int blocksize)
{
  // 该入口没有校验片数参数，解析阶段必须先限定 m 为二。
  reed_sol_r6_encode(k, w, data, coding, blocksize);
}

// RAID6 修复使用通用矩阵解码器恢复缺片。
int ErasureCodeJerasureReedSolomonRAID6::jerasure_decode(int *erasures,
                                                         char **data,
                                                         char **coding,
                                                         int blocksize)
{
  // 传入与专用编码对应的双校验矩阵，并标明首行全为一。
  return jerasure_matrix_decode(k, m, w, matrix, 1, erasures, data, coding, blocksize);
}

// 将数据变化分别并入 RAID6 的两种校验关系。
void ErasureCodeJerasureReedSolomonRAID6::apply_delta(const shard_id_map<bufferptr> &in,
                                                      shard_id_map<bufferptr> &out)
{
  // 首校验直接异或，第二校验按预生成的第二行系数乘加。
  matrix_apply_delta(in, out, k, w, matrix);
}

// 计算双校验编码所需的字节边界，默认采用整条带模式。
unsigned ErasureCodeJerasureReedSolomonRAID6::get_alignment() const
{
  // 此类解析器未读取逐片开关，只有成员为真才返回单片对齐量。
  if (per_chunk_alignment) {
    return w * LARGEST_VECTOR_WORDSIZE;
  } else {
    // 先按 k 片合计整数宽度，单片未对齐时改按向量宽度计算。
    unsigned alignment = k*w*sizeof(int);
    if ( ((w*sizeof(int))%LARGEST_VECTOR_WORDSIZE) )
      alignment = k*w*LARGEST_VECTOR_WORDSIZE;
    return alignment;
  }
}

// 限制 RAID6 的校验片数和有限域字宽。
int ErasureCodeJerasureReedSolomonRAID6::parse(ErasureCodeProfile &profile,
					       ostream *ss)
{
  // 先解析实际片数，再比对构造函数指定的双校验布局。
  int err = ErasureCodeJerasure::parse(profile, ss);
  // 不等于二时保留错误返回，提示中的默认值不会让这次创建成功。
  if (m != stoi(DEFAULT_M)) {
    *ss << "ReedSolomonRAID6: m=" << m
        << " must be 2 for RAID6: revert to 2" << std::endl;
    err = -EINVAL;
  }
  // 解码和差量乘加共用字宽，任一不支持的取值都会阻止准备矩阵。
  if (w != 8 && w != 16 && w != 32) {
    *ss << "ReedSolomonRAID6: w=" << w
	<< " must be one of {8, 16, 32} : revert to 8 " << std::endl;
    err = -EINVAL;
  }
  return err;
}

// 为专用编码器的逆运算和增量更新保存双校验系数。
void ErasureCodeJerasureReedSolomonRAID6::prepare()
{
  // 与其他算法的准备阶段互斥，锁只持有到本函数退出。
  std::lock_guard lock(jerasure_init_mutex);
  // 矩阵由实例持有，行数由 RAID6 构造函数固定为二。
  matrix = reed_sol_r6_coding_matrix(k, w);
}

// 
// ErasureCodeJerasureCauchy
//
// Cauchy 全量编码复用提前优化的包操作序列。
void ErasureCodeJerasureCauchy::jerasure_encode(char **data,
                                                char **coding,
                                                int blocksize)
{
  // 按每片字节数和单包字节数在各个包组重复执行调度表。
  jerasure_schedule_encode(k, m, w, schedule,
                           data, coding, blocksize, packetsize);
}

// 根据此次缺片组合按需构造解码操作。
int ErasureCodeJerasureCauchy::jerasure_decode(int *erasures,
                                               char **data,
                                               char **coding,
                                               int blocksize)
{
  // 传入位矩阵而非固定编码表，末参一要求生成优化调度。
  return jerasure_schedule_decode_lazy(k, m, w, bitmatrix,
                                       erasures, data, coding, blocksize, packetsize, 1);
}

// 差量写需要能直接追溯到原数据包的操作。
void ErasureCodeJerasureCauchy::apply_delta(const shard_id_map<bufferptr> &in,
                                            shard_id_map<bufferptr> &out)
{
  // 简单表保留源片到校验片的直接关系，便于按本次改动筛选。
  schedule_apply_delta(in, out, k, w, packetsize, simple_schedule);
}

// 将 Cauchy 包组大小换算成当前模式的对齐单位。
unsigned ErasureCodeJerasureCauchy::get_alignment() const
{
  // 逐片模式先取一组 w 个包的长度。
  if (per_chunk_alignment) {
    unsigned alignment = w * packetsize;
    unsigned modulo = alignment % LARGEST_VECTOR_WORDSIZE;
    // 组长若非向量宽度的倍数，只补到下一向量边界。
    if (modulo)
      alignment += LARGEST_VECTOR_WORDSIZE - modulo;
    return alignment;
  } else {
    // 整条带模式还要计入数据片数和整数宽度。
    unsigned alignment = k*w*packetsize*sizeof(int);
    // 检查单片能否对齐，不能时以向量宽度替换整数宽度。
    if ( ((w*packetsize*sizeof(int))%LARGEST_VECTOR_WORDSIZE) )
      alignment = k*w*packetsize*LARGEST_VECTOR_WORDSIZE;
    return alignment;
  }
}

// 在通用布局之外取得 Cauchy 调度使用的包长和对齐模式。
int ErasureCodeJerasureCauchy::parse(ErasureCodeProfile &profile,
				     ostream *ss)
{
  // 先读取片数和字宽，保留通用校验的错误。
  int err = ErasureCodeJerasure::parse(profile, ss);
  // 包长以字节计，此处只做整数转换，未调用 Liberation 的包长检查。
  err |= to_int("packetsize", profile, &packetsize, DEFAULT_PACKETSIZE, ss);
  // 对齐开关缺省为假，选择整条带补齐。
  err |= to_bool("jerasure-per-chunk-alignment", profile,
		 &per_chunk_alignment, "false", ss);
  return err;
}

// 在派生类持锁期间把临时系数矩阵转换为实例长期使用的三张表。
void ErasureCodeJerasureCauchy::prepare_schedule(int *matrix)
{
  // 把域元素展开为比特关系，供重建时按缺片组合生成操作。
  bitmatrix = jerasure_matrix_to_bitmatrix(k, m, w, matrix);
  // 全量编码可以复用中间结果，预先生成优化表。
  schedule = jerasure_smart_bitmatrix_to_schedule(k, m, w, bitmatrix);
  // 增量更新按源片独立筛选操作，另存直接展开的简单表。
  simple_schedule = jerasure_dumb_bitmatrix_to_schedule(k, m, w, bitmatrix);
}

// 工厂初始化失败也会析构，按实际构造进度分别释放各表。
ErasureCodeJerasureCauchy::~ErasureCodeJerasureCauchy()
{
  // 位矩阵是单块内存，存在时直接释放。
  if (bitmatrix)
    free(bitmatrix);
  // 两张调度表各含多条操作，分别交给库的配套函数回收。
  if (schedule)
    jerasure_free_schedule(schedule);
  if (simple_schedule)
    jerasure_free_schedule(simple_schedule);
}

// 
// ErasureCodeJerasureCauchyOrig
//
// 从原始 Cauchy 系数构造编码和解码所需的表。
void ErasureCodeJerasureCauchyOrig::prepare()
{
  // 锁覆盖矩阵生成和调度转换，避免与其他实例的库初始化交错。
  std::lock_guard lock(jerasure_init_mutex);
  // 仅此阶段需要原始系数，展开后保留的是独立的位矩阵和调度表。
  int *matrix = cauchy_original_coding_matrix(k, m, w);
  prepare_schedule(matrix);
  // 转换完成即可归还临时矩阵。
  free(matrix);
}

// 
// ErasureCodeJerasureCauchyGood
//
// 从改良的 Cauchy 系数生成与原始变体相同形式的执行表。
void ErasureCodeJerasureCauchyGood::prepare()
{
  // 生成器使用库内共享变量，持锁到本次准备结束以隔离并发调用。
  std::lock_guard lock(jerasure_init_mutex);
  // 按当前布局选取系数，再展开为全量和增量两套调度。
  int *matrix = cauchy_good_general_coding_matrix(k, m, w);
  prepare_schedule(matrix);
  // 临时系数不参与后续请求，释放后由实例继续持有展开结果。
  free(matrix);
}

// 
// ErasureCodeJerasureLiberation
//
// 三种派生布局共用这套清理路径，未完成初始化的指针可为空。
ErasureCodeJerasureLiberation::~ErasureCodeJerasureLiberation()
{
  // 位矩阵由库分配成连续数组，按单块内存归还。
  if (bitmatrix)
    free(bitmatrix);
  // 分别回收全量编码表和差量表内部的操作列表。
  if (schedule)
    jerasure_free_schedule(schedule);
  if (simple_schedule)
    jerasure_free_schedule(simple_schedule);
}

// 按所选 Liberation 系列算法生成的调度表计算校验。
void ErasureCodeJerasureLiberation::jerasure_encode(char **data,
                                                    char **coding,
                                                    int blocksize)
{
  // 每片按包组执行同一张优化表，结果写到校验地址数组。
  jerasure_schedule_encode(k, m, w, schedule, data,
                           coding, blocksize, packetsize);
}

// 用当前变体的位矩阵按需推导缺片恢复步骤。
int ErasureCodeJerasureLiberation::jerasure_decode(int *erasures,
                                                    char **data,
                                                    char **coding,
                                                    int blocksize)
{
  // 末参一启用优化调度，解码状态原样传回公共清理路径。
  return jerasure_schedule_decode_lazy(k, m, w, bitmatrix, erasures, data,
                                       coding, blocksize, packetsize, 1);
}

// 用当前变体的直接包关系更新已有校验内容。
void ErasureCodeJerasureLiberation::apply_delta(const shard_id_map<bufferptr> &in,
                                                shard_id_map<bufferptr> &out)
{
  // 传入简单表，避免把全量调度中的中间结果当作数据差量。
  schedule_apply_delta(in, out, k, w, packetsize, simple_schedule);
}

// 此系列以整个条带为单位计算包组对齐字节数。
unsigned ErasureCodeJerasureLiberation::get_alignment() const
{
  // 每片按 w 个包乘整数宽度计算，再汇总 k 片。
  unsigned alignment = k*w*packetsize*sizeof(int);
  // 若单片无法落在向量边界，改用向量宽度计算整条带。
  if ( ((w*packetsize*sizeof(int))%LARGEST_VECTOR_WORDSIZE) )
    alignment = k*w*packetsize*LARGEST_VECTOR_WORDSIZE;
  return alignment;
}

// 限制数据片数不能超过当前算法的字宽。
bool ErasureCodeJerasureLiberation::check_k(ostream *ss) const
{
  // 等于 w 仍允许通过，超过时由解析器汇总错误。
  if (k > w) {
    *ss << "k=" << k << " must be less than or equal to w=" << w << std::endl;
    return false;
  } else {
    return true;
  }
}

// Liberation 要求字宽大于二且在支持的素数表内。
bool ErasureCodeJerasureLiberation::check_w(ostream *ss) const
{
  // 先排除过小字宽，再查表决定能否构造位矩阵。
  if (w <= 2 || !is_prime(w)) {
    *ss <<  "w=" << w << " must be greater than two and be prime" << std::endl;
    return false;
  } else {
    return true;
  }
}

// 单独拒绝零包长，避免包组遍历步长为零。
bool ErasureCodeJerasureLiberation::check_packetsize_set(ostream *ss) const
{
  // 此项只检查非零，整数倍约束由另一项检查负责。
  if (packetsize == 0) {
    *ss << "packetsize=" << packetsize << " must be set" << std::endl;
    return false;
  } else {
    return true;
  }
}

// 检查每个包是否可以按完整的整数单元处理。
bool ErasureCodeJerasureLiberation::check_packetsize(ostream *ss) const
{
  // 有余数表示包边界切入整数内部，向上层报告失败。
  if ((packetsize%(sizeof(int))) != 0) {
    *ss << "packetsize=" << packetsize
	<< " must be a multiple of sizeof(int) = " << sizeof(int) << std::endl;
    return false;
  } else {
    return true;
  }
}

// 联合校验失败时把三项默认值同步写回配置和实例，保留原校验片数。
int ErasureCodeJerasureLiberation::revert_to_default(ErasureCodeProfile &profile,
						     ostream *ss)
{
  int err = 0;
  *ss << "reverting to k=" << DEFAULT_K << ", w="
      << DEFAULT_W << ", packetsize=" << DEFAULT_PACKETSIZE << std::endl;
  // 用具体变体的默认片数覆盖配置，再读回数值成员。
  profile["k"] = DEFAULT_K;
  err |= to_int("k", profile, &k, DEFAULT_K, ss);
  // 字宽也随变体变化，不能统一使用 Liberation 的默认值。
  profile["w"] = DEFAULT_W;
  err |= to_int("w", profile, &w, DEFAULT_W, ss);
  // 恢复公共包长并汇总转换状态，外层仍会返回参数错误。
  profile["packetsize"] = DEFAULT_PACKETSIZE;
  err |= to_int("packetsize", profile, &packetsize, DEFAULT_PACKETSIZE, ss);
  return err;
}

// 汇总 Liberation 和 BlaumRoth 的共同限制，字宽检查由具体变体决定。
int ErasureCodeJerasureLiberation::parse(ErasureCodeProfile &profile,
					 ostream *ss)
{
  // 先保留通用解析结果，再读供包组运算使用的字节数。
  int err = ErasureCodeJerasure::parse(profile, ss);
  err |= to_int("packetsize", profile, &packetsize, DEFAULT_PACKETSIZE, ss);

  bool error = false;
  // 独立检查片数与字宽，使两类不合法参数都能留下说明。
  if (!check_k(ss))
    error = true;
  // 虚调用允许 BlaumRoth 改用相邻整数的素性条件。
  if (!check_w(ss))
    error = true;
  // 零包长已单独报错，非零才继续检查整数倍关系。
  if (!check_packetsize_set(ss) || !check_packetsize(ss))
    error = true;
  // 只有这些额外检查失败才重置三项参数，重置后仍拒绝本次创建。
  if (error) {
    revert_to_default(profile, ss);
    err = -EINVAL;
  }
  return err;
}

// 直接生成 Liberation 位矩阵，无需先转换域系数矩阵。
void ErasureCodeJerasureLiberation::prepare()
{
  // 持共享锁完成整个建表过程，退出时自动释放。
  std::lock_guard lock(jerasure_init_mutex);
  // 根据数据片数和字宽确定包之间的异或关系。
  bitmatrix = liberation_coding_bitmatrix(k, w);
  // 优化表用于整片编码，简单表用于按数据来源筛选差量。
  schedule = jerasure_smart_bitmatrix_to_schedule(k, m, w, bitmatrix);
  simple_schedule = jerasure_dumb_bitmatrix_to_schedule(k, m, w, bitmatrix);
}

// 
// ErasureCodeJerasureBlaumRoth
//
// 用 BlaumRoth 的专属条件替代父类对 w 本身的素数要求。
bool ErasureCodeJerasureBlaumRoth::check_w(ostream *ss) const
{
  // back in Firefly, w = 7 was the default and produced usable
  // chunks. Tolerate this value for backward compatibility.
  // 旧布局的七是特例，必须先放行，否则下一步会因八不是素数而拒绝。
  if (w == 7)
    return true;
  // 其余字宽必须大于二，且加一后命中有限素数表。
  if (w <= 2 || !is_prime(w+1)) {
    *ss <<  "w=" << w << " must be greater than two and "
    << "w+1 must be prime" << std::endl;
    return false;
  } else {
    return true;
  }
}

// 为 BlaumRoth 变体建立独立的位矩阵和两套操作序列。
void ErasureCodeJerasureBlaumRoth::prepare()
{
  // 与其他实例串行访问库的初始化路径，函数返回即解锁。
  std::lock_guard lock(jerasure_init_mutex);
  // 用校验通过的字宽构造本变体的包关系。
  bitmatrix = blaum_roth_coding_bitmatrix(k, w);
  // 从同一位矩阵生成全量优化表和逐源差量表。
  schedule = jerasure_smart_bitmatrix_to_schedule(k, m, w, bitmatrix);
  simple_schedule = jerasure_dumb_bitmatrix_to_schedule(k, m, w, bitmatrix);
}

// 
// ErasureCodeJerasureLiber8tion
//
// Liber8tion 固定双校验和八位字宽，独立于父类的素数检查。
int ErasureCodeJerasureLiber8tion::parse(ErasureCodeProfile &profile,
					 ostream *ss)
{
  // 直接调用公共解析器，以免八被父类的素数条件拒绝。
  int err = ErasureCodeJerasure::parse(profile, ss);
  // 校验片数必须是二，仅此项出错时不会触发下方的参数重置。
  if (m != stoi(DEFAULT_M)) {
    *ss << "liber8tion: m=" << m << " must be " << DEFAULT_M
        << " for liber8tion: revert to " << DEFAULT_M << std::endl;
    err = -EINVAL;
  }
  // 位矩阵生成器没有字宽入参，必须在这里限定为八。
  if (w != stoi(DEFAULT_W)) {
    *ss << "liber8tion: w=" << w << " must be " << DEFAULT_W
        << " for liber8tion: revert to " << DEFAULT_W << std::endl;
    err = -EINVAL;
  }
  // 继续解析包长，即使前面已经记录了布局错误。
  err |= to_int("packetsize", profile, &packetsize, DEFAULT_PACKETSIZE, ss);

  bool error = false;
  // 沿用数据片数不超过字宽的限制。
  if (!check_k(ss))
    error = true;
  // 此变体只检查包长非零，没有调用父类的整数倍检查。
  if (!check_packetsize_set(ss))
    error = true;
  // 片数上限或非零检查失败才回填默认参数，错误仍返回工厂。
  if (error) {
    revert_to_default(profile, ss);
    err = -EINVAL;
  }
  return err;
}

// 用固定八位布局初始化 Liber8tion 的包调度。
void ErasureCodeJerasureLiber8tion::prepare()
{
  // 在共享锁保护下生成全部表，锁不延伸到后续分片运算。
  std::lock_guard lock(jerasure_init_mutex);
  // 字宽和校验片数已固定，生成位矩阵时只需传入数据片数。
  bitmatrix = liber8tion_coding_bitmatrix(k);
  // 分别保留整片编码和差量更新所需的操作序列。
  schedule = jerasure_smart_bitmatrix_to_schedule(k, m, w, bitmatrix);
  simple_schedule = jerasure_dumb_bitmatrix_to_schedule(k, m, w, bitmatrix);
}
