// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 FUJITSU LIMITED
 * Copyright (C) 2013,2014 Cloudwatt <libre.licensing@cloudwatt.com>
 * Copyright (C) 2014 Red Hat <contact@redhat.com>
 *
 * Author: Takanori Nakao <nakao.takanori@jp.fujitsu.com>
 * Author: Takeshi Miyamae <miyamae.takeshi@jp.fujitsu.com>
 * Author: Loic Dachary <loic@dachary.org>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <cerrno>
#include <algorithm>
#include "common/debug.h"
#include "common/strtol.h"
#include "ErasureCodeShec.h"
extern "C" {
#include "jerasure.h"
#include "galois.h"

// 候选方阵先由本地消元函数筛选，实际求逆另由 Jerasure 完成。
extern int calc_determinant(int *matrix, int dim);
// 从库取得稠密校验表后，SHEC 再按分组清零部分系数。
extern int* reed_sol_vandermonde_coding_matrix(int k, int m, int w);
}

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix _prefix(_dout)

using namespace std;
using namespace ceph;


static ostream& _prefix(std::ostream* _dout)
{
  return *_dout << "ErasureCodeShec: ";
}

// 工厂交付实例前依次确定分片布局、系数表和通用配置。
int ErasureCodeShec::init(ErasureCodeProfile &profile,
			  ostream *ss)
{
  int err = 0;
  // 调用具体算法的解析器，得到建表所需的四个整数。
  err |= parse(profile);
  // 布局无效时立即退出，避免按非法维度分配矩阵。
  if (err)
    return err;
  // 此时分组方式和有限域字宽均已确定，可以复用同配置的矩阵。
  prepare();
  // 将故障域等通用参数交给基类，失败时已缓存的表仍归插件。
  return ErasureCode::init(profile, ss);
}

// 根据逻辑条带的字节宽度计算补齐后每个分片的长度。
unsigned int ErasureCodeShec::get_chunk_size(unsigned int stripe_width) const
{
  // 先按整条带的对齐量求余，避免逐片取整导致各片长度不同。
  unsigned alignment = get_alignment();
  unsigned tail = stripe_width % alignment;
  // 只有尾部不足一个对齐单位时才增加填充字节。
  unsigned padded_length = stripe_width + (tail ? (alignment - tail) : 0);

  // 对齐量包含因子 k，除法不应截掉任何字节。
  ceph_assert(padded_length % k == 0);
  return padded_length / k;
}

// 旧接口先校验整数分片号，再为目标集合规划所需的读取来源。
IGNORE_DEPRECATED
[[deprecated]]
int ErasureCodeShec::_minimum_to_decode(const set<int> &want_to_read,
				       const set<int> &available_chunks,
				       set<int> *minimum_chunks)
{
  // 缺少结果容器时无法交回选片结果。
  if (!minimum_chunks) return -EINVAL;

  // 可用编号会直接作为数组下标，先排除负数和越过最后一个校验片的值。
  for (set<int>::iterator it = available_chunks.begin(); it != available_chunks.end(); ++it){
    if (*it < 0 || k+m <= *it) return -EINVAL;
  }

  // 目标集合也可能含越界编号，检查完毕前保留调用者原有结果。
  for (set<int>::iterator it = want_to_read.begin(); it != want_to_read.end(); ++it){
    if (*it < 0 || k+m <= *it) return -EINVAL;
  }

  // 用三个等长数组分别记录请求、可用和最终选中的槽位。
  int want[k + m];
  int avails[k + m];
  int minimum[k + m];

  // 先清除所有标志，避免未列出的分片被当作可用输入。
  memset(want, 0, sizeof(want));
  memset(avails, 0, sizeof(avails));
  memset(minimum, 0, sizeof(minimum));
  // 本次规划覆盖原结果，后续找不到方案时集合保持为空。
  (*minimum_chunks).clear();

  // 标出所有目标，已有目标也可能需要直接读取。
  for (set<int>::const_iterator i = want_to_read.begin();
       i != want_to_read.end();
       ++i) {
    want[*i] = 1;
  }

  // 单独标记可用来源，使算法能区分缺失目标和未请求分片。
  for (set<int>::const_iterator i = available_chunks.begin();
       i != available_chunks.end();
       ++i) {
    avails[*i] = 1;
  }

  {
    // 最多需要求解 k 个数据变量，预留方阵及两个方向的编号映射。
    int decoding_matrix[k*k];
    int dm_row[k];
    int dm_column[k];
    memset(decoding_matrix, 0, sizeof(decoding_matrix));
    memset(dm_row, 0, sizeof(dm_row));
    memset(dm_column, 0, sizeof(dm_column));
    // 传入真值只做选片，搜索失败对上层统一报告读取错误。
    if (shec_make_decoding_matrix(true, want, avails, decoding_matrix, dm_row, dm_column, minimum) < 0) {
      return -EIO;
    }
  }

  // 仅把算法标记为必读的全局分片号送回旧接口。
  for (int i = 0; i < k + m; i++) {
    if (minimum[i] == 1) minimum_chunks->insert(i);
  }

  return 0;
}
END_IGNORE_DEPRECATED

// 按强类型分片号规划一次读取，调用本身不发出分片请求。
int ErasureCodeShec::_minimum_to_decode(const shard_id_set &want_to_read,
				       const shard_id_set &available_chunks,
				       shard_id_set *minimum_chunks)
{
  // 空输出指针属于调用参数错误。
  if (!minimum_chunks) return -EINVAL;

  // 先验证可用分片落在数据区或校验区内。
  for (shard_id_set::const_iterator it = available_chunks.begin(); it != available_chunks.end(); ++it){
    if (*it < 0 || k+m <= *it) return -EINVAL;
  }

  // 对目标做相同边界检查，再允许用编号索引栈数组。
  for (shard_id_set::const_iterator it = want_to_read.begin(); it != want_to_read.end(); ++it){
    if (*it < 0 || k+m <= *it) return -EINVAL;
  }

  // 每个全局分片占一个标志位，三个数组各自表达独立的集合。
  int want[k + m];
  int avails[k + m];
  int minimum[k + m];

  // 未列出的编号从零开始，防止参与后续缓存键计算。
  memset(want, 0, sizeof(want));
  memset(avails, 0, sizeof(avails));
  memset(minimum, 0, sizeof(minimum));
  // 通过参数检查后再清空输出，搜索失败也不会遗留旧方案。
  (*minimum_chunks).clear();

  // 将请求编号展开为目标标记，允许同时请求数据与校验。
  for (shard_id_t shard : want_to_read) {
    want[static_cast<int>(shard)] = 1;
  }

  // 记录可用于本次求解的来源，未必全部需要读取。
  for (shard_id_t shard : available_chunks) {
    avails[static_cast<int>(shard)] = 1;
  }

  {
    // 为公共求解器提供工作区，规划调用只消费最终读集合。
    int decoding_matrix[k*k];
    int dm_row[k];
    int dm_column[k];
    memset(decoding_matrix, 0, sizeof(decoding_matrix));
    memset(dm_row, 0, sizeof(dm_row));
    memset(dm_column, 0, sizeof(dm_column));
    // 规划时允许命中已有逆矩阵，未命中也无需执行求逆。
    if (shec_make_decoding_matrix(true, want, avails, decoding_matrix, dm_row, dm_column, minimum) < 0) {
      // 目前的可用集合无法满足目标，由读流水线决定能否补读。
      return -EIO;
    }
  }

  // 扫描数据和校验两段，把选中项转换回强类型编号。
  for (int i = 0; i < k + m; i++) {
    if (minimum[i] == 1) minimum_chunks->insert(shard_id_t(i));
  }

  return 0;
}

// 旧代价接口只根据来源是否存在来选片。
IGNORE_DEPRECATED
[[deprecated]]
int ErasureCodeShec::minimum_to_decode_with_cost(const set<int> &want_to_read,
						 const map<int, int> &available,
						 set<int> *minimum_chunks)
{
  set <int> available_chunks;

  // 提取映射的键，忽略各来源的整数代价。
  for (map<int, int>::const_iterator i = available.begin();
       i != available.end();
       ++i)
    available_chunks.insert(i->first);

  // 复用普通选片流程，保留参数错误和不可恢复的区别。
  return _minimum_to_decode(want_to_read, available_chunks, minimum_chunks);
}
END_IGNORE_DEPRECATED

// 强类型代价接口也沿用按分片依赖选取来源的策略。
int ErasureCodeShec::minimum_to_decode_with_cost(const shard_id_set &want_to_read,
						 const shard_id_map<int> &available,
						 shard_id_set *minimum_chunks)
{
  shard_id_set available_chunks;

  // 所有出现在映射中的分片都可用，代价值不影响顺序。
  for (shard_id_map<int>::const_iterator i = available.begin();
       i != available.end();
       ++i)
    available_chunks.insert(i->first);

  // 用相同目标和提取出的来源集合执行恢复规划。
  return _minimum_to_decode(want_to_read, available_chunks, minimum_chunks);
}

// 旧编码入口先准备完整条带，计算结束后才裁剪返回集合。
IGNORE_DEPRECATED
[[deprecated]]
int ErasureCodeShec::encode(const set<int> &want_to_encode,
			    const bufferlist &in,
			    map<int, bufferlist> *encoded)
{
  // 从布局取得数据区和校验区的范围，裁剪时两段都要检查。
  unsigned int k = get_data_chunk_count();
  unsigned int m = get_chunk_count() - k;
  bufferlist out;

  // 要求调用者提供空表，避免覆盖已有分片。
  if (!encoded || !encoded->empty()){
    return -EINVAL;
  }

  // 由基类按分片长度拆分输入、补齐尾部并准备校验空间。
  // 兼容后端通过 ECUtilL 按条带调用此入口，分片发送由后端另行安排。
  int err = encode_prepare(in, *encoded);
  // 准备失败时直接传播错误，不能用不完整的指针表编码。
  if (err)
    return err;
  // 此重载会计算全部校验，目标集合只在下一步生效。
  encode_chunks(want_to_encode, encoded);
  // 逐片删除未请求的输出，参与计算的数据也可能在这里移除。
  for (unsigned int i = 0; i < k + m; i++) {
    if (want_to_encode.count(i) == 0)
      encoded->erase(i);
  }
  return 0;
}

// 旧分片接口从同一张表取出所有数据和校验的连续地址。
[[deprecated]]
int ErasureCodeShec::encode_chunks(const set<int> &want_to_encode,
				   map<int, bufferlist> *encoded)
{
  char *chunks[k + m];
  // 按全局编号排列指针，使第 k 项恰好是首个校验缓冲区。
  for (int i = 0; i < k + m; i++){
    chunks[i] = (*encoded)[i].c_str();
  }
  // 用首片的字节数代表各片长度，一次计算全部校验。
  shec_encode(&chunks[0], &chunks[k], (*encoded)[0].length());
  return 0;
}
END_IGNORE_DEPRECATED

// 新接口将分离的输入和输出映射拼成库要求的完整指针数组。
int ErasureCodeShec::encode_chunks(const shard_id_map<bufferptr> &in,
                                   shard_id_map<bufferptr> &out)
{
  char *chunks[k + m]; //TODO don't use variable length arrays
  // 先清空指针槽，单片字节数由后续缓冲区确定。
  memset(chunks, 0, sizeof(char*) * (k + m));
  uint64_t size = 0;

  // 按输入编号定位数据，向库传递原缓冲区地址而不复制内容。
  for (auto &&[shard, ptr] : in) {
    // 尚未取得非零长度时用当前块定长，后续块必须等长。
    if (size == 0) {
      size = ptr.length();
    } else {
      ceph_assert(size == ptr.length());
    }
    // 库接口接收可写指针，此处只借用输入数据作为编码源。
    chunks[static_cast<int>(shard)] = const_cast<char*>(ptr.c_str());
  }

  // 输出缓冲区按全局编号填入同一张表，同号时后写的地址生效。
  for (auto &&[shard, ptr] : out) {
    // 没有输入长度时可由输出确定长度，否则检查读写范围一致。
    if (size == 0) {
      size = ptr.length();
    } else {
      ceph_assert(size == ptr.length());
    }
    chunks[static_cast<int>(shard)] = ptr.c_str();
  }

  char *zeros = nullptr;

  // 只给两张表都没提供的槽补地址，已有缓冲区保持不变。
  for (shard_id_t i; i < k + m; ++i) {
    if (in.contains(i) || out.contains(i)) continue;

    // 首次遇到空槽才分配一片大小的工作区，并把初值清零。
    if (zeros == nullptr) {
      zeros = (char*)malloc(size);
      memset(zeros, 0, size);
    }

    // 所有空槽共用此地址，包括未提供的校验输出槽。
    chunks[static_cast<int>(i)] = zeros;
  }

  // 前 k 个地址供读取，余下 m 个地址供写入校验。
  shec_encode(&chunks[0], &chunks[k], size);

  // 同步编码返回后库不再使用工作区，共享地址只释放一次。
  if (zeros != nullptr) free(zeros);

  return 0;
}

// 旧解码入口先尝试直接满足请求，确有缺片才构造完整工作区。
IGNORE_DEPRECATED
[[deprecated]]
int ErasureCodeShec::_decode(const set<int> &want_to_read,
			    const map<int, bufferlist> &chunks,
			    map<int, bufferlist> *decoded)
{
  vector<int> have;

  // 输出表必须存在且为空，防止把旧结果混入本次解码。
  if (!decoded || !decoded->empty()){
    return -EINVAL;
  }
  // 请求非空却没有任何来源时，连分片字节数也无法确定。
  if (!want_to_read.empty() && chunks.empty()) {
    // i need to get the blocksize from the first element of chunks
    return -1;
  }

  // 按有序映射的遍历顺序收集已有编号，供集合包含判断使用。
  have.reserve(chunks.size());
  for (map<int, bufferlist>::const_iterator i = chunks.begin();
       i != chunks.end();
       ++i) {
    have.push_back(i->first);
  }
  // 已有分片覆盖全部目标时无需计算恢复矩阵。
  if (includes(
	have.begin(), have.end(), want_to_read.begin(), want_to_read.end())) {
    // 只把请求的缓冲链放入结果，额外来源不随直接读取返回。
    for (set<int>::iterator i = want_to_read.begin();
	 i != want_to_read.end();
	 ++i) {
      (*decoded)[*i] = chunks.find(*i)->second;
    }
    return 0;
  }
  unsigned int k = get_data_chunk_count();
  unsigned int m = get_chunk_count() - k;
  // 进入恢复路径时输入必非空，以首片确定统一的工作区长度。
  unsigned blocksize = (*chunks.begin()).second.length();
  // 为每个槽建立地址，方程可能还要恢复未直接请求的数据。
  for (unsigned int i =  0; i < k + m; i++) {
    // 缺片先分配对齐空间，此时缓冲区尚无有效恢复内容。
    if (chunks.find(i) == chunks.end()) {
      bufferlist tmp;
      bufferptr ptr(buffer::create_aligned(blocksize, SIMD_ALIGN));
      tmp.push_back(ptr);
      // 将分配的空间装入对应结果槽，供点积直接写入。
      tmp.claim_append((*decoded)[i]);
      (*decoded)[i].swap(tmp);
    } else {
      // 已有分片沿用输入内容，并按向量运算要求重整对齐。
      (*decoded)[i] = chunks.find(i)->second;
      (*decoded)[i].rebuild_aligned(SIMD_ALIGN);
    }
  }
  // 用原始输入判断可用性，结果表中已分配的槽不能据此算作已读。
  return decode_chunks(want_to_read, chunks, decoded);
}

// 从旧接口的完整工作区区分已有来源和本次必须重建的目标。
[[deprecated]]
int ErasureCodeShec::decode_chunks(const set<int> &want_to_read,
				   const map<int, bufferlist> &chunks,
				   map<int, bufferlist> *decoded)
{
  // 工作区各片等长，传给库的是单片字节数。
  unsigned blocksize = (*chunks.begin()).second.length();
  int erased[k + m];
  int erased_count = 0;
  int avails[k + m];
  char *data[k];
  char *coding[m];

  // 每个槽先假定无需恢复，再根据输入与请求的交集更新状态。
  for (int i = 0; i < k + m; i++) {
    erased[i] = 0;
    // 原始输入缺少该片时，结果表里的预留地址不能用于读取。
    if (chunks.find(i) == chunks.end()) {
      // 只有请求范围内的缺片增加恢复计数。
      if (want_to_read.count(i) > 0) {
	erased[i] = 1;
	erased_count++;
      }
      avails[i] = 0;
    } else {
      // 原始输入中存在的片可作为方程右侧的已知量。
      avails[i] = 1;
    }
    // 前 k 项按原编号寻址，后 m 项去掉数据区偏移后索引校验数组。
    if (i < k)
      data[i] = (*decoded)[i].c_str();
    else
      coding[i - k] = (*decoded)[i].c_str();
  }

  // 存在缺失目标才求解，否则已有缓冲区即可满足请求。
  if (erased_count > 0) {
    // 恢复读完成后，兼容后端通过 ECUtilL 消费此处写入的目标分片。
    return shec_decode(erased, avails, data, coding, blocksize);
  } else {
    return 0;
  }
}
END_IGNORE_DEPRECATED

// 按分片地址组织本次解码，调用者需用两张表覆盖求解器访问的槽。
int ErasureCodeShec::decode_chunks(const shard_id_set &want_to_read,
                                   shard_id_map<bufferptr> &in,
                                   shard_id_map<bufferptr> &out)
{
  unsigned int size = 0;
  int erased[k + m];
  int erased_count = 0;
  int avails[k + m];
  char *data[k];
  char *coding[m];

  // 输入项提供已读内容，各项长度按单片字节数核对。
  for (auto &&[shard, ptr] : in) {
    if (size == 0) {
      size = ptr.length();
    } else {
      ceph_assert(size == ptr.length());
    }

    // 以 k 为界分别填入数据指针和从零编号的校验指针。
    if (shard < k) {
      data[static_cast<int>(shard)] = ptr.c_str();
    } else {
      coding[static_cast<int>(shard) - k] = ptr.c_str();
    }
    // 已读槽可以参与求解，无需作为缺失目标重建。
    avails[static_cast<int>(shard)] = 1;
    erased[static_cast<int>(shard)] = 0;
  }

  // 输出项提供恢复空间，尚无输入长度时由它确定块长。
  for (auto &&[shard, ptr] : out) {
    if (size == 0) {
      size = ptr.length();
    } else {
      // 点积按统一长度写入，输出必须和已确定的块长一致。
      ceph_assert(size == ptr.length());
    }

    // 按同一分界放置目标地址，校验编号换算成矩阵行号。
    if (shard < k) {
      data[static_cast<int>(shard)] = ptr.c_str();
    } else {
      coding[static_cast<int>(shard) - k] = ptr.c_str();
    }
    // 输出仅有空间，不能作为已知分片参与选片。
    avails[static_cast<int>(shard)] = 0;
    // 请求命中的输出才算显式擦除目标，其他输出留作辅助空间。
    if (want_to_read.count(shard) > 0) {
      erased[static_cast<int>(shard)] = 1;
      erased_count++;
    } else {
      // 未请求不等于可用，求解时仍可能需要补出这一列。
      erased[static_cast<int>(shard)] = 0;
    }
  }

  // 缺失目标数为零时不调用矩阵解码器，直接返回成功。
  if (erased_count > 0) {
    return shec_decode(erased, avails, data, coding, size);
  } else {
    return 0;
  }
}

//
// ErasureCodeShecReedSolomonVandermonde
//

// 使用准备好的稀疏校验系数对等长分片执行整块编码。
void ErasureCodeShecReedSolomonVandermonde::shec_encode(char **data,
					     char **coding,
					     int blocksize)
{
  // 库按矩阵的 m 行分别写入校验块，块长按字节传入。
  jerasure_matrix_encode(k, m, w, matrix, data, coding, blocksize);
}

// 将目标缺失标记与可用来源一并传给矩阵解码器。
int ErasureCodeShecReedSolomonVandermonde::shec_decode(int *erased,
					    int *avails,
					    char **data,
					    char **coding,
					    int blocksize)
{
  // 保留恢复失败的返回值，上一层据此决定是否继续使用结果。
  return shec_matrix_decode(erased, avails, data, coding, blocksize);
}

// 利用线性编码的性质，以新旧数据异或值表示本次修改。
void ErasureCodeShecReedSolomonVandermonde::encode_delta(const bufferptr &old_data,
                                                         const bufferptr &new_data,
                                                         bufferptr *delta_maybe_in_place)
{
  // 结果对象与旧数据对象不同时，先把旧字节复制到差量区。
  if (&old_data != delta_maybe_in_place) {
    memcpy(delta_maybe_in_place->c_str(), old_data.c_str(), delta_maybe_in_place->length());
  }
  // 直接借用新数据地址，异或结果写回差量缓冲区。
  char *new_data_p = const_cast<char*>(new_data.c_str());
  char *delta_p = delta_maybe_in_place->c_str();
  // 以目标长度为准执行原地异或，复用旧块时旧内容随之被覆盖。
  galois_region_xor(new_data_p, delta_p, delta_maybe_in_place->length());
}

// 把每个修改过的数据片对各校验片的贡献累加到原校验内容。
void ErasureCodeShecReedSolomonVandermonde::apply_delta(const shard_id_map<bufferptr> &in,
                                                        shard_id_map<bufferptr> &out)
{
  // 调用方须提供非空输入，首项长度确定本轮更新字节数。
  auto first = in.begin();
  const unsigned blocksize = first->second.length();

  // 逐个处理数据差量，跳过落在校验编号区的输入。
  for (auto const& [datashard, databuf] : in) {
    if (datashard >= k) {
      continue;
    }
    // 对每个差量遍历目标校验，数据编号不需要更新校验值。
    for (auto const& [codingshard, codingbuf] : out) {
      if (codingshard < k) {
        continue;
      }
      // 校验缓冲区必须能按本轮块长完整参与乘加。
      ceph_assert(codingbuf.length() == blocksize);
      char* input_data = const_cast<char*>(databuf.c_str());
      char* output_data = codingbuf.c_str();
      // 按有限域字宽选择乘法实现，末参为一表示把乘积异或到已有结果。
      switch (w) {
        // We always update one parity at a time, so specify the correct row
        // in the matrix for this particular parity
        // 校验编号减 k 得到行号，数据编号给出该行中的列号。
        case 8:
          galois_w08_region_multiply(
              input_data,
              matrix[static_cast<int>(datashard) + (k * (static_cast<int>(codingshard) - k))],
              blocksize, output_data, 1);
          break;
        // 十六位运算沿用相同的系数布局，块长仍以字节计。
        case 16:
          galois_w16_region_multiply(
              input_data,
              matrix[static_cast<int>(datashard) + (k * (static_cast<int>(codingshard) - k))],
              blocksize, output_data, 1);
          break;
        // 三十二位分支也只取当前校验行，零系数使该数据差量无贡献。
        case 32:
          galois_w32_region_multiply(
              input_data,
              matrix[static_cast<int>(datashard) + (k * (int(codingshard) - k))],
              blocksize, output_data, 1);
          break;
      }
    }
  }
}

// 计算整条带的对齐字节数，使均分后每片长度为字宽乘整数大小的倍数。
unsigned ErasureCodeShecReedSolomonVandermonde::get_alignment() const
{
  return k*w*sizeof(int);
}

// 解析决定矩阵布局的参数，布局错误会终止初始化，字宽错误可回退。
int ErasureCodeShecReedSolomonVandermonde::parse(const ErasureCodeProfile &profile)
{
  int err = 0;
  // k, m, c
  // 只有三项全部缺省才整体采用默认布局。
  if (profile.find("k") == profile.end() &&
      profile.find("m") == profile.end() &&
      profile.find("c") == profile.end()){
    dout(10) << "(k, m, c) default to " << "(" << DEFAULT_K
	     << ", " << DEFAULT_M << ", " << DEFAULT_C << ")" << dendl;
    // 默认四个数据片、三个校验片，覆盖参数为二。
    k = DEFAULT_K; m = DEFAULT_M; c = DEFAULT_C;
  // 只提供其中一部分时拒绝拼接默认值，以免改变指定布局的含义。
  } else if (profile.find("k") == profile.end() ||
	     profile.find("m") == profile.end() ||
	     profile.find("c") == profile.end()){
    dout(10) << "(k, m, c) must be chosen" << dendl;
    err = -EINVAL;
  } else {
    // 三项齐全后分别保留原始字符串和转换错误。
    std::string err_k, err_m, err_c, value_k, value_m, value_c;
    value_k = profile.find("k")->second;
    value_m = profile.find("m")->second;
    value_c = profile.find("c")->second;
    // 按十进制严格转换，先确认文本有效再比较数值范围。
    k = strict_strtol(value_k.c_str(), 10, &err_k);
    m = strict_strtol(value_m.c_str(), 10, &err_m);
    c = strict_strtol(value_c.c_str(), 10, &err_c);

    // 任一转换失败均拒绝该组配置，按 k、m、c 顺序报告首个错误。
    if (!err_k.empty() || !err_m.empty() || !err_c.empty()){
      if (!err_k.empty()){
	derr << "could not convert k=" << value_k << "to int" << dendl;
      } else if (!err_m.empty()){
	derr << "could not convert m=" << value_m << "to int" << dendl;
      } else if (!err_c.empty()){
	derr << "could not convert c=" << value_c << "to int" << dendl;
      }
      err = -EINVAL;
    // 至少要有一个数据列，条带才能均分。
    } else if (k <= 0){
      derr << "k=" << k
	   << " must be a positive number" << dendl;
      err = -EINVAL;
    // 至少要有一个校验行可供重建。
    } else if (m <= 0){
      derr << "m=" << m
	   << " must be a positive number" << dendl;
      err = -EINVAL;
    // 覆盖参数为零无法为数据列分配有效校验覆盖。
    } else if (c <= 0){
      derr << "c=" << c
	   << " must be a positive number" << dendl;
      err = -EINVAL;
    // 每组覆盖参数不能超过该组行数，总量也受 m 限制。
    } else if (m < c){
      derr << "c=" << c
	   << " must be less than or equal to m=" << m << dendl;
      err = -EINVAL;
    // 本实现允许的矩阵数据列数上限为十二。
    } else if (k > 12){
      derr << "k=" << k
	   << " must be less than or equal to 12" << dendl;
      err = -EINVAL;
    // 两个分片位图在缓存签名中各占二十位，总片数不能越界。
    } else if (k+m > 20){
      derr << "k+m=" << k+m
	   << " must be less than or equal to 20" << dendl;
      err = -EINVAL;
    // 校验行数还受数据列数限制，不能仅检查总片数。
    } else if (k<m){
      derr << "m=" << m
	   << " must be less than or equal to k=" << k << dendl;
      err = -EINVAL;
    }
  }

  // 布局出错时在字宽解析和缓存查找之前返回。
  if (err) {
    derr << "(k, m, c)=(" << k << ", " << m << ", " << c
	 << ") is not a valid parameter." << dendl;
    return err;
  }

  dout(10) << "(k, m, c) set to " << "(" << k << ", " << m << ", "
	   << c << ")"<< dendl;

  // w
  // 字宽可以单独省略，此时使用八位有限域。
  if (profile.find("w") == profile.end()){
    dout(10) << "w default to " << DEFAULT_W << dendl;
    w = DEFAULT_W;
  } else {
    std::string err_w, value_w;
    value_w = profile.find("w")->second;
    // 显式指定的字宽先按十进制解析。
    w = strict_strtol(value_w.c_str(), 10, &err_w);

    // 非整数只触发字宽回退，已验证的布局仍然有效。
    if (!err_w.empty()){
      derr << "could not convert w=" << value_w << "to int" << dendl;
      dout(10) << "w default to " << DEFAULT_W << dendl;
      w = DEFAULT_W;

    // 整数若不在预初始化的三种字宽中，同样回退到默认值。
    } else if (w != 8 && w != 16 && w != 32) {
      derr << "w=" << w
	   << " must be one of {8, 16, 32}" << dendl;
      dout(10) << "w default to " << DEFAULT_W << dendl;
      w = DEFAULT_W;

    } else {
      dout(10) << "w set to " << w << dendl;
    }
  }
  return 0;
}

// 为当前实例取得共享编码矩阵，矩阵的寿命由插件缓存管理。
void ErasureCodeShecReedSolomonVandermonde::prepare()
{
  // setup shared encoding table
  // 加锁查找的是存放矩阵地址的槽，返回时查表锁已释放。
  int** p_enc_table =
    tcache.getEncodingTable(technique, k, m, c, w);

  // 在锁外检查槽内容，空槽表示此次需要尝试构造系数表。
  if (!*p_enc_table) {
    dout(10) << "[ cache tables ] creating coeff for k=" <<
      k << " m=" << m << " c=" << c << " w=" << w << dendl;

    // 在缓存锁外执行分组搜索和矩阵生成，其他实例也可能同时建表。
    matrix = shec_reedsolomon_coding_matrix(technique);

    // either our new created table is stored or if it has been
    // created in the meanwhile the locally allocated table will be
    // freed by setEncodingTable
    // 交回新表并采用锁内复查后选定的地址，重复构造的副本会被释放。
    matrix = tcache.setEncodingTable(technique, k, m, c, w, matrix);

    dout(10) << "matrix = " << dendl;
    for (int i=0; i<m; i++) {
      char mat[k+1];
      for (int j=0; j<k; j++) {
        if (matrix[i*k+j] > 0) {
          mat[j] = '1';
        } else {
          mat[j] = '0';
        }
      }
      mat[k] = '\0';
      dout(10) << mat << dendl;
    }
  } else {
    // 已有表时直接借用其地址，实例不保留私有副本。
    matrix = *p_enc_table;
  }

  dout(10) << " [ technique ] = " <<
    ((technique == MULTIPLE) ? "multiple" : "single") << dendl;

  // 两种合法枚举值分别对应建表时的真假分支。
  ceph_assert((technique == SINGLE) || (technique == MULTIPLE));

}

// ErasureCodeShec::
// Mearged from shec.cc.

// 估算单片丢失时的平均读取片数，分组搜索以较小的估值为优。
double ErasureCodeShec::shec_calc_recovery_efficiency1(int k, int m1, int m2, int c1, int c2){
  // 每个数据列记录覆盖它的校验行中最短的跨度。
  int r_eff_k[k];
  double r_e1;
  int i, rr, cc, start, end;
  int first_flag;

  // 任一组覆盖参数超过行数就不能按该方案计算。
  if (m1 < c1 || m2 < c2) return -1;
  // 空组不能分担任何覆盖量。
  if ((m1 == 0 && c1 != 0) || (m2 == 0 && c2 != 0)) return -1;

  // 用超过所有合法跨度的初值，让首次覆盖确定该列的代价。
  for (i=0; i<k; i++) r_eff_k[i] = 100000000;
  r_e1 = 0;

  // 第一组按校验行遍历，整数除法决定各行在数据环上的覆盖边界。
  for (rr=0; rr<m1; rr++){
    start = ((rr*k)/m1) % k;
    end = (((rr+c1)*k)/m1) % k;
    // 首尾重合表示覆盖整圈，强制先访问一列再判断是否结束。
    for (cc=start, first_flag=1; first_flag || cc!=end; cc=(cc+1)%k){
      first_flag = 0;
      // 恢复一列需读一片校验及该行其余数据，合计恰为行跨度。
      r_eff_k[cc] = std::min(r_eff_k[cc], ((rr+c1)*k)/m1 - (rr*k)/m1);
    }
    // 若丢的是校验片，则须读该行覆盖的全部数据片。
    r_e1 += ((rr+c1)*k)/m1 - (rr*k)/m1;
  }

  // 第二组独立划分区间，继续与第一组留下的逐列最小值比较。
  for (rr=0; rr<m2; rr++){
    start = ((rr*k)/m2) % k;
    end = (((rr+c2)*k)/m2) % k;
    // 通过取模跨越末列，同样允许覆盖整个数据环。
    for (cc=start, first_flag=1; first_flag || cc!=end; cc=(cc+1)%k){
      first_flag = 0;
      // 多行覆盖同一数据片时只保留读取片数最少的选择。
      r_eff_k[cc] = std::min(r_eff_k[cc], ((rr+c2)*k)/m2 - (rr*k)/m2);
    }
    // 第二组的每个校验片也各自计入一次丢失代价。
    r_e1 += ((rr+c2)*k)/m2 - (rr*k)/m2;
  }

  // 把各数据片的最低代价加入已有的校验片代价总和。
  for (i=0; i<k; i++){
    r_e1 += r_eff_k[i];
  }

  // 按所有分片等权取平均，未引入各来源的网络代价。
  r_e1 /= (k+m1+m2);

  return r_e1;
}

// 先确定校验分组，再把稠密范德蒙矩阵裁成对应的稀疏矩阵。
int* ErasureCodeShec::shec_reedsolomon_coding_matrix(int is_single)
{
  int *matrix;
  int rr, cc, start, end;
  int m1, m2, c1, c2;

  // 只接受库初始化时支持的字宽，正常配置解析已处理回退。
  if (w != 8 && w != 16 && w != 32) return NULL;

  // 多组模式的枚举值为零，进入候选划分搜索。
  if (!is_single){
    // 先用负索引表示尚未选定划分，合法方案的平均代价小于初始上界。
    int c1_best = -1, m1_best = -1;
    double min_r_e1 = 100.0;

    // create all multiple shec pattern and choose best.

    // 交换两组不会改变平均代价，只枚举第一组覆盖量不超过一半的情形。
    for (c1=0; c1 <= c/2; c1++){
      // 遍历第一组行数，剩余行和覆盖量全部分配给第二组。
      for (m1=0; m1 <= m; m1++){
        c2 = c-c1;
        m2 = m-m1;

        // 跳过任一组行数不足以承担覆盖量的划分。
        if (m1 < c1 || m2 < c2) continue;
        // 空组只能分配零覆盖量。
        if ((m1 == 0 && c1 != 0) || (m2 == 0 && c2 != 0)) continue;
        // 有行的组必须承担覆盖量，允许两项同为零来表示不用该组。
        if ((m1 != 0 && c1 == 0) || (m2 != 0 && c2 == 0)) continue;

        // minimize r_e1

        if (true) {
          double r_e1;
          // 对每个有效划分计算单片恢复的平均读取量。
          r_e1 = shec_calc_recovery_efficiency1(k, m1, m2, c1, c2);
          // 改善超过浮点比较阈值才替换，持平时保留先遍历到的方案。
          if (min_r_e1 - r_e1 > std::numeric_limits<double>::epsilon() &&
	      r_e1 < min_r_e1) {
            // 只保存第一组参数，第二组可由总量相减还原。
            min_r_e1 = r_e1;
            c1_best = c1;
            m1_best = m1;
          }
        }
      }
    }
    // 用获选划分恢复两组的实际行数和覆盖量。
    m1 = m1_best;
    c1 = c1_best;
    m2 = m - m1_best;
    c2 = c - c1_best;
  } else {
    // 单组模式让第一组为空，所有校验行使用第二组的区间规则。
    m1 = 0;
    c1 = 0;
    m2 = m;
    c2 = c;
  }

  // create matrix
  // 先保留库生成的全部系数，后续只把不参与某行校验的列置零。
  matrix = reed_sol_vandermonde_coding_matrix(k, m, w);

  // 第一组逐行求覆盖区间的补集，清零方向与估算时遍历覆盖区间相反。
  for (rr=0; rr<m1; rr++){
    end = ((rr*k)/m1) % k;
    start = (((rr+c1)*k)/m1) % k;
    // 首尾相等时补集为空，整行保留原始系数。
    for (cc=start; cc!=end; cc=(cc+1)%k){
      matrix[cc + rr*k] = 0;
    }
  }

  // 第二组从自己的第零行重新计算环形边界。
  for (rr=0; rr<m2; rr++){
    end = ((rr*k)/m2) % k;
    start = (((rr+c2)*k)/m2) % k;
    for (cc=start; cc!=end; cc=(cc+1)%k){
      // 写入完整矩阵时跨过第一组的 m1 行，避免覆盖前一组。
      matrix[cc + (rr+m1)*k] = 0;
    }
  }

  // 返回新分配的系数表，由准备阶段交给缓存接管。
  return matrix;
}

// 在可用分片中搜索能解出目标的方程组，按调用阶段返回读集合或同时给出逆矩阵。
int ErasureCodeShec::shec_make_decoding_matrix(bool prepare, int *want_, int *avails,
                                               int *decoding_matrix, int *dm_row, int *dm_column,
                                               int *minimum)
{
  // 用超过最大方阵阶数的值表示尚无解，另记已选方案的校验片数。
  int mindup = k+1, minp = k+1;
  int want[k + m];

  memset(want, 0, sizeof(want));

  // 复制调用者的目标标记，后续扩展依赖不会改变原始恢复请求。
  for (int i = 0; i < k + m; ++i) {
    want[i] = want_[i];
  }

  // 逐行检查请求中缺失的校验片，已有校验无需在此展开。
  for (int i = 0; i < m; ++i) {
    if (want[i + k] && !avails[i + k]) {
      // 只把非零系数对应的数据列纳入目标，之后才能重新编码该校验。
      for (int j=0; j < k; ++j) {
        if (matrix[i * k + j] > 0) {
          want[j] = 1;
        }
      }
    }
  }

  // 按扩展后的目标和可用集合查表，命中时读集合及行列映射一并取回。
  if (tcache.getDecodingTableFromCache(decoding_matrix,
                                       dm_row, dm_column, minimum,
                                       technique,
                                       k, m, c, w,
                                       want, avails)) {
    // 命中直接视为成功，跳过子集枚举和求逆。
    return 0;
  }

  // 从空集开始枚举 m 个校验片的所有子集，每一位代表一条校验方程。
  for (unsigned long long pp = 0; pp < (1ull << m); ++pp) {

    // select parity chunks
    // 每轮重新收集选中的校验行号，行号尚未加上数据区偏移。
    int ek = 0;
    int p[m];
    for (int i=0; i < m; ++i) {
      // 将位图中置位的行连续写入候选数组，计数即所选校验片数。
      if (pp & (1ull << i)) {
        p[ek++] = i;
      }
    }
    // 比当前方案用更多校验片的组合直接剪枝，即使其覆盖列可能不同。
    if (ek > minp) {
      continue;
    }

    // Are selected parity chunks avail?
    bool ok = true;
    // 逐个检查候选行对应的全局校验片是否可读。
    for (int i = 0; i < ek && ok; i++) {
      // 任一来源缺失就终止本轮检查，不能把它当作已知方程。
      if (!avails[k+p[i]]) {
        ok = false;
        break;
      }
    }

    // 不可读的组合跳过建矩阵步骤，继续尝试下一组。
    if (!ok) {
      continue;
    }

    // 行标记覆盖全部输入来源，列标记只对应数据变量。
    int tmprow[k + m];
    int tmpcolumn[k];
    // 清空本轮行列标记，不能沿用上一组合的依赖。
    for (int i = 0; i < k + m; i++) {
      tmprow[i] = 0;
    }
    for (int i = 0; i < k; i++) {
      tmpcolumn[i] = 0;
    }

    // 先纳入所有必须恢复却读不到的数据列，防止漏掉未被校验覆盖的目标。
    for (int i=0; i < k; i++) {
      if (want[i] && !avails[i]) {
        tmpcolumn[i] = 1;
      }
    }

    // Parity chunks which are used to recovery erased data chunks, are added to tmprow.
    // 每个选中的校验提供一条方程，并引入其依赖的所有数据变量。
    for (int i = 0; i < ek; i++) {
      tmprow[k + p[i]] = 1;
      for (int j = 0; j < k; j++) {
        int element = matrix[(p[i]) * k + j];
        // 非零系数才引入变量，包括请求之外可能需要一起恢复的缺片。
        if (element != 0) {
          tmpcolumn[j] = 1;
        }
        // 已知数据可额外提供一条单位行方程，重复依赖由标记去重。
        if (element != 0 && avails[j] == 1) {
          tmprow[j] = 1;
        }
      }
    }

    // 分别统计去重后的可读方程数和涉及的数据列数。
    int dup_row = 0, dup_column = 0, dup = 0;
    for (int i = 0; i < k + m; i++) {
      if (tmprow[i]) {
        dup_row++;
      }
    }

    // 列数包含已知数据和待恢复数据，只统计前 k 个编号。
    for (int i = 0; i < k; i++) {
      if (tmpcolumn[i]) {
        dup_column++;
      }
    }

    // 此处只对方阵尝试求逆，行列数不等就换下一种组合。
    if (dup_row != dup_column) {
      continue;
    }
    dup = dup_row;
    // 零阶说明无需解数据方程，仍可能需要直读或重算校验片。
    if (dup == 0) {
      mindup = dup;
      // 将两张映射都标为空，后续不会为此方案执行数据点积。
      for (int i = 0; i < k; i++) {
        dm_row[i] = -1;
      }
      for (int i = 0; i < k; i++) {
        dm_column[i] = -1;
      }
      // 已经达到零阶下界，停止枚举其余校验组合。
      break;
    }

    // minimum is updated.
    // 只检验比现有方案阶数更小的方阵，同阶候选不会替换它。
    if (dup < mindup) {
      int tmpmat[dup * dup];
      {
        // 按全局分片号顺序压紧被选中的方程行。
        for (int i = 0, row = 0; i < k + m; i++) {
          if (tmprow[i]) {
            // 每行只保留参与本轮求解的数据列，列序与后续映射一致。
            for (int j = 0, column = 0; j < k; j++) {
              if (tmpcolumn[j]) {
                // 已知数据直接等于对应变量，因此使用单位矩阵中的一行。
                if (i < k) {
                  tmpmat[row * dup + column] = (i == j ? 1 : 0);
                } else {
                  // 校验来源则按全局编号减 k 取出原编码系数。
                  tmpmat[row * dup + column] = matrix[(i - k) * k + j];
                }
                column++;
              }
            }
            row++;
          }
        }
      }
      // 候选筛选固定按八位有限域消元，稍后的实际求逆使用配置字宽。
      int det = calc_determinant(tmpmat, dup);

      // 仅在筛选结果非零时保存该组合，零值让搜索继续。
      if (det != 0) {
        int row_id = 0;
        int column_id = 0;
        // 清除旧方案的行列尾项，负一标记新映射的有效范围。
        for (int i = 0; i < k; i++) {
          dm_row[i] = -1;
        }
        for (int i = 0; i < k; i++) {
          dm_column[i] = -1;
        }

        // 记录当前阶数，后续只考虑更小的方阵。
        mindup = dup;
        // 保存每条方程对应的原始分片号，供构造待读集合。
        for (int i=0; i < k + m; i++) {
          if (tmprow[i]) {
            dm_row[row_id++] = i;
          }
        }
        // 记录压缩列号到原始数据片号的映射，恢复时据此找到写入地址。
        for (int i=0; i < k; i++) {
          if (tmpcolumn[i]) {
            dm_column[column_id++] = i;
          }
        }
        // 收紧后续组合允许使用的校验片数量。
        minp = ek;
      }
    }
  }


  // 仍为初始哨兵说明没有候选通过筛选，规划入口会把失败转换为读取错误。
  if (mindup == k+1) {
    dout(10) << __func__ << ": can't find recover matrix." << dendl;
    return -1;
  }

  // 重新生成全局编号下的读集合，必须在行编号压缩之前完成。
  for (int i = 0; i < k + m; i++) {
    minimum[i] = 0;
  }

  // 所选方程的右侧都来自实际分片，遇到负一即停止。
  for (int i=0; i < k && dm_row[i] != -1; i++) {
    minimum[dm_row[i]] = 1;
  }

  // 还要读取已可用的目标数据，包括为重算校验而扩展出的依赖。
  for (int i = 0; i < k; ++i) {
    if (want[i] && avails[i]) {
      minimum[i] = 1;
    }
  }

  // 再检查请求中可用但未被方程选中的校验片。
  for (int i = 0; i < m; ++i) {
    if (want[k + i] && avails[k + i] && !minimum[k + i]) {
      // 如果该行需要目标之外的数据，直接读取现有校验可免去额外依赖。
      for (int j = 0; j < k; ++j) {
        if (matrix[i * k + j] > 0 && !want[j]) {
          // 找到一个这样的依赖即可标记直读，无需继续查看本行。
          minimum[k + i] = 1;
          break;
        }
      }
    }
  }

  // 无数据方程时读集合已就绪，无需求逆或写入解码缓存。
  if (mindup == 0) {
    return 0;
  }

  // 依据胜出方案重建紧凑方阵，供库执行原地消元。
  int tmpmat[mindup * mindup];
  for (int i=0; i < mindup; i++) {
    for (int j=0; j < mindup; j++) {
      // 数据来源用原始行列号比较，构造对应的单位行。
      if (dm_row[i] < k) {
        tmpmat[i * mindup + j] = (dm_row[i] == dm_column[j] ? 1 : 0);
      } else {
        // 校验来源保留原矩阵中被选列的系数。
        tmpmat[i * mindup + j] = matrix[(dm_row[i] - k) * k + dm_column[j]];
      }
    }
    // 构造完当前行后，再把全局来源号改成点积接口使用的局部编号。
    if (dm_row[i] < k) {
      for (int j = 0; j < mindup; j++) {
        // 在列映射中找到该数据片对应的局部地址槽。
        if (dm_row[i] == dm_column[j]) {
          dm_row[i] = j;
        }
      }
    } else {
      // 校验区起点从 k 改为方阵阶数，校验区内的相对编号不变。
      dm_row[i] -= (k - mindup);
    }
  }

  // 仅规划读取时到此结束，不为尚未收到的分片计算逆矩阵。
  if (prepare) {
    return 0;
  }

  // 真正解码时按实例字宽求逆，返回值决定本次求解是否成功。
  int ret = jerasure_invert_matrix(tmpmat, decoding_matrix, mindup, w);

  // 写缓存发生在返回求逆状态之前，此处没有按返回值过滤失败结果。
  tcache.putDecodingTableToCache(decoding_matrix, dm_row, dm_column, minimum, technique,
                                 k, m, c, w, want, avails);

  // 将库的求逆状态传回解码路径，负值会阻止本次点积。
  return ret;
}

// 利用紧凑逆矩阵恢复缺失数据，再按原矩阵重算指定校验。
int ErasureCodeShec::shec_matrix_decode(int *want, int *avails, char **data_ptrs,
                                        char **coding_ptrs, int size)
{
  int decoding_matrix[k*k];
  int dm_row[k], dm_column[k];
  int minimum[k + m];

  // 清空系数并把映射初值设为负一，零阶方案不会访问数据列。
  memset(decoding_matrix, 0, sizeof(decoding_matrix));
  memset(dm_row, -1, sizeof(dm_row));
  memset(dm_column, -1, sizeof(dm_column));
  memset(minimum, -1, sizeof(minimum));

  // 不支持的字宽直接失败，避免交给库执行点积。
  if (w != 8 && w != 16 && w != 32) return -1;

  // 传入假值要求可实际执行的逆矩阵，搜索或求逆失败即退出。
  if (shec_make_decoding_matrix(false, want, avails, decoding_matrix,
                                dm_row, dm_column, minimum) < 0) {
    return -1;
  }

  // Get decoding matrix size
  int dm_size = 0;
  // 统计有效来源数，遇到首个负一停止，满阶时最多读取 k 项。
  for (int i = 0; i < k; i++) {
    if (dm_row[i] == -1) {
      break;
    }
    dm_size++;
  }

  // 按紧凑列序重排指针，计算结果仍直接落在原数据缓冲区。
  char *dm_data_ptrs[dm_size];
  for (int i = 0; i < dm_size; i++) {
    dm_data_ptrs[i] = data_ptrs[dm_column[i]];
  }

  // Decode the data drives
  // 遍历方阵涉及的全部数据列，辅助缺片也可能需要一并解出。
  for (int i = 0; i < dm_size; i++) {
    // 只写尚不可用的列，已有数据保持原值供其他点积读取。
    if (!avails[dm_column[i]]) {
      // 逆矩阵第 i 行结合局部来源映射，生成第 i 个紧凑数据块。
      jerasure_matrix_dotprod(dm_size, w, decoding_matrix + (i * dm_size),
                              dm_row, i, dm_data_ptrs, coding_ptrs, size);
    }
  }

  // Re-encode any erased coding devices
  // 数据恢复结束后再检查原请求，避免重算无关的缺失校验片。
  for (int i = 0; i < m; i++) {
    if (want[k+i] && !avails[k+i]) {
      // 使用完整编码行和原始分片编号，将结果写回第 i 个校验缓冲区。
      jerasure_matrix_dotprod(k, w, matrix + (i * k), NULL, i+k,
                              data_ptrs, coding_ptrs, size);
    }
  }

  // 返回成功只表示本地缓冲区计算完成，后续传输和落盘由后端负责。
  return 0;
}
