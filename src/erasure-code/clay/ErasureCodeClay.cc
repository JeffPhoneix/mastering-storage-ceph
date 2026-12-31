// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Indian Institute of Science <office.ece@iisc.ac.in>
 *
 * Author: Myna Vajha <mynaramana@gmail.com>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */

#include <errno.h>
#include <algorithm>

#include "ErasureCodeClay.h"

#include "common/debug.h"
#include "erasure-code/ErasureCodePlugin.h"
#include "include/ceph_assert.h"
#include "include/str_map.h"
#include "include/stringify.h"
#include "osd/osd_types.h"


#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix _prefix(_dout)

#define LARGEST_VECTOR_WORDSIZE 16
#define talloc(type, num) (type *) malloc(sizeof(type)*(num))

/* The new EC API work for Clay requires significant testing. We ignore all
 * deprecated function use in this file until that refactor is done.
 */
IGNORE_DEPRECATED

using namespace std;
using namespace ceph;
static ostream& _prefix(std::ostream* _dout)
{
  return *_dout << "ErasureCodeClay: ";
}

// 用整数快速幂计算平面总数和各列位权，调用处使用非负指数。
static int pow_int(int a, int x) {
  // 指数为零时循环不执行，最低位的位权因此为一。
  int power = 1;
  // 每轮消耗指数的一位，计算过程中没有检查整数溢出。
  while (x) {
    // 当前位为一才把相应的底数幂计入结果。
    if (x & 1) power *= a;
    // 指数右移一位，底数平方后对应下一位的权重。
    x /= 2;
    a *= a;
  }
  return power;
}

// 释放历次编解码留在实例中的中间数据。
ErasureCodeClay::~ErasureCodeClay()
{
  // 遍历包含虚拟节点的内部编号，清空已分配的缓冲链。
  for (int i = 0; i < q*t; i++) {
    if (U_buf[i].length() != 0) U_buf[i].clear();
  }
}

// 先确定 Clay 布局，再按各自的参数创建平面码和配对码。
int ErasureCodeClay::init(ErasureCodeProfile &profile,
			  ostream *ss)
{
  int r;
  // 解析结果决定两个子码的配置，出错时不能继续创建子码。
  r = parse(profile, ss);
  if (r)
    return r;

  // 由基类读入公共放置参数，失败时直接把错误交回外层工厂。
  r = ErasureCode::init(profile, ss);
  if (r)
    return r;
  // 两个子码都通过同一注册表按配置中的插件名实例化。
  ErasureCodePluginRegistry &registry = ErasureCodePluginRegistry::instance();
  // 平面内的标量码需要容纳补零后的全部节点。
  r = registry.factory(mds.profile["plugin"],
		       directory,
		       mds.profile,
		       &mds.erasure_code,
		       ss);
  // 第一个工厂失败时跳过配对码，避免后续结果覆盖错误。
  if (r)
    return r;
  // 即使插件名相同，配对码也需要独立的二加二配置。
  r = registry.factory(pft.profile["plugin"],
		       directory,
		       pft.profile,
		       &pft.erasure_code,
		       ss);
  // 第二次创建的状态决定外层工厂能否交出 Clay 实例。
  return r;

}

// 按完整条带向上取整，使每片都能等分为对齐的子块。
unsigned int ErasureCodeClay::get_chunk_size(unsigned int stripe_width) const
{
  // 用一字节条带查询配对码所需的最小分片字节数。
  unsigned int alignment_scalar_code = pft.erasure_code->get_chunk_size(1);
  // 一个对齐单位覆盖 k 个数据片中每个平面各一个标量块。
  unsigned int alignment = sub_chunk_no * k * alignment_scalar_code;
  
  // 先补齐条带再均分，返回的是单片字节数。
  return round_up_to(stripe_width, alignment) / k;
}

// 直接向平面码查询最小粒度，条带补齐另由分片大小计算负责。
size_t ErasureCodeClay::get_minimum_granularity()
{
  return mds.erasure_code->get_minimum_granularity();
}

// ECCommonL 用此入口选择读取范围，ECBackendL 收到回包后还会用它复查能否重建。
[[deprecated]]
int ErasureCodeClay::minimum_to_decode(const set<int> &want_to_read,
				       const set<int> &available,
				       map<int, vector<pair<int, int>>> *minimum)
{
  // 当前判定始终为零，下面按助手选区间的分支不会执行。
  if (is_repair(want_to_read, available)) {
    return minimum_to_repair(want_to_read, available, minimum);
  } else {
    // 基类在目标齐全时只取目标，否则选前 k 个可用整片，不足时返回负的 EIO。
    return ErasureCode::minimum_to_decode(want_to_read, available, minimum);
  }
}

// 恢复缺片时，ECUtilL 按条带传入回包切片和完整片长，供这里判断输入布局。
[[deprecated]]
int ErasureCodeClay::decode(const set<int> &want_to_read,
			    const map<int, bufferlist> &chunks,
			    map<int, bufferlist> *decoded, int chunk_size)
{
  set<int> avail;
  // 以实际收到的分片号重建可用集合，规划时选中的分片可能读失败。
  for ([[maybe_unused]] auto& [node, bl] : chunks) {
    avail.insert(node);
    (void)bl;  // silence -Wunused-variable
  }

  // 只有允许修复且首片短于完整片长时才按紧排子块解释回包。
  if (is_repair(want_to_read, avail) && 
         ((unsigned int)chunk_size > chunks.begin()->second.length())) {
    return repair(want_to_read, chunks, decoded, chunk_size);
  } else {
    // 基类在目标齐全时直接取值，有缺片时准备输出并回调本类的整片解码。
    return ErasureCode::_decode(want_to_read, chunks, decoded);
  }
}

void p(const set<int> &s) { cerr << s; } // for gdb

// 把校验位置当作擦除项生成校验，结果由 ECTransactionL 组织成各分片的写事务。
int ErasureCodeClay::encode_chunks(const set<int> &want_to_encode,
				   map<int, bufferlist> *encoded)
{
  map<int, bufferlist> chunks;
  set<int> parity_chunks;
  // 基类已为全部分片备好等长空间，取第零片确定字节数。
  int chunk_size = (*encoded)[0].length();

  // 这里算出全部校验，基类随后按请求集合删除不需要的片。
  for (int i = 0; i < k + m; i++) {
    // 数据片沿用原编号并共享底层数据。
    if (i < k) {
      chunks[i] = (*encoded)[i];
    } else {
      // 校验片绕过中间的 nu 个补零位置，同时登记为待求节点。
      chunks[i+nu] = (*encoded)[i];
      parity_chunks.insert(i+nu);
    }
  }

  // 虚拟数据片只在本次计算中存在，整片置零后作为已知输入。
  for (int i = k; i < k + nu; i++) {
    bufferptr buf(buffer::create_aligned(chunk_size, SIMD_ALIGN));
    buf.zero();
    chunks[i].push_back(std::move(buf));
  }

  // 分层计算通过共享的校验缓冲区把结果写回调用方。
  int res = decode_layered(parity_chunks, &chunks);
  // 无论返回状态如何，都先解除对补零片的引用。
  for (int i = k ; i < k + nu; i++) {
    // need to clean some of the intermediate chunks here!!
    chunks[i].clear();
  }
  return res;
}

#if 0 \
/* This code was partially tested, so keeping code, but we need more
 * refactoring and testing before it is ready for production.
 */
int ErasureCodeClay::encode_chunks(const std::map<int, bufferptr> &in, 
                                   std::map<int, bufferptr> &out)
{
  map<int, bufferlist> chunks;
  set<int> parity_chunks;
  unsigned int size = 0;
  auto& nonconst_in = const_cast<std::map<int, bufferptr>&>(in);

  for (auto &&[shard, ptr] : nonconst_in) {
    if (size == 0) size = ptr.length();
    else ceph_assert(size == ptr.length());
    chunks[shard].append(nonconst_in[shard]);
  }

  for (auto &&[shard, ptr] : out) {
    if (size == 0) size = ptr.length();
    else ceph_assert(size == ptr.length());
    chunks[shard+nu].append(out[shard]);
    parity_chunks.insert(shard+nu);
  }

  for (int i = k; i < k + nu; i++) {
    bufferptr buf(buffer::create_aligned(size, SIMD_ALIGN));
    buf.zero();
    chunks[i].push_back(std::move(buf));
  }

  int res = decode_layered(parity_chunks, &chunks);
  for (int i = k ; i < k + nu; i++) {
    // need to clean some of the intermediate chunks here!!
    chunks[i].clear();
  }
  return res;
}
#endif

// 客户端读经 decode_concat、恢复读经 decode 进入基类 _decode，缺片时都在这里重建。
int ErasureCodeClay::decode_chunks(const set<int> &want_to_read,
				   const map<int, bufferlist> &chunks,
				   map<int, bufferlist> *decoded)
{
  set<int> erasures;
  map<int, bufferlist> coded_chunks;

  // 遍历全部实际片，输入表的键决定哪些位置已有数据。
  for (int i = 0; i < k + m; i++) {
    if (chunks.count(i) == 0) {
      // 校验片的内部编号要跨过虚拟数据区。
      erasures.insert(i < k ? i : i+nu);
    }
    // 即使输入缺片，基类也应已分配对应的可写输出。
    ceph_assert(decoded->count(i) > 0);
    // 内部表引用输出缓冲区，使分层计算结果直接留在 decoded 中。
    coded_chunks[i < k ? i : i+nu] = (*decoded)[i];
  }
  // 第零片即使丢失也已有等长的输出空间。
  int chunk_size = coded_chunks[0].length();

  // 为缩短码补回已知的全零数据片，不把它们计作擦除。
  for (int i = k; i < k+nu; i++) {
    bufferptr buf(buffer::create_aligned(chunk_size, SIMD_ALIGN));
    buf.zero();
    coded_chunks[i].push_back(std::move(buf));
  }

  // 用与编码相同的内部编号和分层顺序恢复缺片。
  int res = decode_layered(erasures, &coded_chunks);
  // 只清理本地补片，外部仍持有实际分片的输出。
  for (int i = k; i < k+nu; i++) {
    coded_chunks[i].clear();
  }
  return res;
}

// 将池配置转换为矩形节点布局和两套标量码参数。
int ErasureCodeClay::parse(ErasureCodeProfile &profile,
			   ostream *ss)
{
  int err = 0;
  // 先解析公共分片映射，后续用按位或积累参数转换错误。
  err = ErasureCode::parse(profile, ss);
  // 未给出数据片数和校验片数时使用四加二布局。
  err |= to_int("k", profile, &k, DEFAULT_K, ss);
  err |= to_int("m", profile, &m, DEFAULT_M, ss);

  // 基类要求至少两个数据片、一个校验片，且实际总数不能超过分片编号上限。
  err |= sanity_check_k_m(k, m, ss);

  // d 默认取除目标外的全部实际分片数。
  err |= to_int("d", profile, &d, std::to_string(k+m-1), ss);

  // check for scalar_mds in profile input
  // 未指定标量码或名称为空时，两种计算都使用 jerasure。
  if (profile.find("scalar_mds") == profile.end() ||
      profile.find("scalar_mds")->second.empty()) {
    mds.profile["plugin"] = "jerasure";
    pft.profile["plugin"] = "jerasure";
  } else {
    std::string p = profile.find("scalar_mds")->second;
    // 只接受下列三种实现，平面码与配对码共用同一种实现。
    if ((p == "jerasure") || (p == "isa") || (p == "shec")) {
      mds.profile["plugin"] = p;
      pft.profile["plugin"] = p;
    } else {
        // 不支持的插件名在创建子码前即以参数错误退出。
        *ss << "scalar_mds " << mds.profile["plugin"] <<
               "is not currently supported, use one of 'jerasure',"<<
               " 'isa', 'shec'" << std::endl;
        err = -EINVAL;
        return err;
    }
  }

  // 算法名缺省时根据标量插件选取默认技术。
  if (profile.find("technique") == profile.end() ||
      profile.find("technique")->second.empty()) {
    // jerasure 和 isa 都以范德蒙德矩阵方案作为默认值。
    if ((mds.profile["plugin"]=="jerasure") || (mds.profile["plugin"]=="isa") ) {
      mds.profile["technique"] = "reed_sol_van";
      pft.profile["technique"] = "reed_sol_van";
    } else {
      // 选用 shec 时，两套配置都默认使用 single 技术。
      mds.profile["technique"] = "single";
      pft.profile["technique"] = "single";
    }
  } else {
    std::string p = profile.find("technique")->second;
    // 显式指定的技术必须属于选定插件在 Clay 中允许的子集。
    if (mds.profile["plugin"] == "jerasure") {
      if ( (p == "reed_sol_van") || (p == "reed_sol_r6_op") || (p == "cauchy_orig")
           || (p == "cauchy_good") || (p == "liber8tion")) {
        // 两个子码采用相同技术，实际维度稍后分别设置。
        mds.profile["technique"] = p;
        pft.profile["technique"] = p;
      } else {
        // jerasure 的技术不在列表中时立即拒绝，不回退到默认值。
        *ss << "technique " << p << "is not currently supported, use one of "
	    << "reed_sol_van', 'reed_sol_r6_op','cauchy_orig',"
	    << "'cauchy_good','liber8tion'"<< std::endl;
        err = -EINVAL;
        return err;
      }
    // isa 此处只允许范德蒙德或柯西矩阵方案。
    } else if (mds.profile["plugin"] == "isa") {
      if ( (p == "reed_sol_van") || (p == "cauchy")) {
        mds.profile["technique"] = p;
        pft.profile["technique"] = p;
      } else {
        // isa 的技术名不匹配时向调用方报告允许值并返回参数错误。
        *ss << "technique " << p << "is not currently supported, use one of"
	    << "'reed_sol_van','cauchy'"<< std::endl;
        err = -EINVAL;
        return err;
      }
    } else {
      // shec 在这里接受 single 和 multiple 两种技术。
      if ( (p == "single") || (p == "multiple")) {
        mds.profile["technique"] = p;
        pft.profile["technique"] = p;
      } else {
        // 其他 shec 技术无法传给子码工厂，直接结束解析。
        *ss << "technique " << p << "is not currently supported, use one of"<<
               "'single','multiple'"<< std::endl;
        err = -EINVAL;
        return err;
      }
    }
  }
  // 下界保证每列至少两个位置，上界排除丢失片自身，因此 m 为一时没有合法的 d。
  if ((d < k + 1) || (d > k + m - 1)) {
    *ss << "value of d " << d
        << " must be within [" << k + 1 << "," << k + m - 1 << "]" << std::endl;
    err = -EINVAL;
    return err;
  }

  // q 是每列节点数，也是平面编号使用的进制。
  q = d - k + 1;
  // 实际片数不能整除列高时，补到下一个 q 的倍数。
  if ((k + m) % q) {
    nu = q - (k + m) % q;
  } else {
    // 整列布局无需虚拟节点，校验片内外编号一致。
    nu = 0;
  }

  // 以补齐后的节点总数检查上限，超过 254 时拒绝该布局。
  if (k+m+nu > 254) {
    err = -EINVAL;
    return err;
  }

  // 选用 shec 时两个子码的参数 c 都固定为二。
  if (mds.profile["plugin"] == "shec") {
    mds.profile["c"] = '2';
    pft.profile["c"] = '2';
  }
  // 平面码把虚拟节点算入数据片，保留实际校验数并固定八位字宽。
  mds.profile["k"] = std::to_string(k+nu);
  mds.profile["m"] = std::to_string(m);
  mds.profile["w"] = '8';

  // 配对码用两个耦合值和两个解耦值组成四个位置。
  pft.profile["k"] = '2';
  pft.profile["m"] = '2';
  pft.profile["w"] = '8';

  // 每列从 q 个位置中选一个，所有列的组合对应片内全部平面。
  t = (k + m + nu) / q;
  sub_chunk_no = pow_int(q, t);

  dout(10) << __func__
	   << " (q,t,nu)=(" << q << "," << t << "," << nu <<")" << dendl;

  // 返回此前累积的配置错误，布局计算结束并不代表解析成功。
  return err;
}

// 判断能否按助手子块修复，当前所有输入都在资格检查前返回零。
int ErasureCodeClay::is_repair(const set<int> &want_to_read,
			       const set<int> &available_chunks) {

  // 可用集合已覆盖全部目标时，无需通过其他片重建。
  if (includes(available_chunks.begin(), available_chunks.end(),
               want_to_read.begin(), want_to_read.end())) return 0;
  // Oops, before the attempt to EC partial reads the fellowing
  // condition was always true as `get_want_to_read_shards()` yields
  // entire stripe. Unfortunately, we built upon this assumption and
  // even `ECUtil::decode()` asserts on chunks being multiply of
  // `chunk_size`.
  // XXX: for now returning 0 and knocking the optimization out.
  // 多目标直接退出，单目标也由紧随的另一分支退出。
  if (want_to_read.size() > 1) return 0;
  else return 0;

  // 以下为被提前返回挡住的单片检查，先把目标换成补齐后的编号。
  int i = *want_to_read.begin();
  int lost_node_id = (i < k) ? i: i+nu;
  // 依次检查同列的其他位置是否可用。
  for (int x = 0; x < q; x++) {
    int node = (lost_node_id/q)*q+x;
    // 这里对所有不小于 k 的位置减去 nu，没有单独跳过虚拟节点。
    node = (node < k) ? node : node-nu;
    if (node != i) { // node in the same group other than erased node
      if (available_chunks.count(node) == 0) return 0;
    }
  }

  // 即使同列满足要求，助手总数也必须达到 d。
  if (available_chunks.size() < (unsigned)d) return 0;
  return 1;
}

// 保留的单片修复规划为每个助手指定相同的一组子块区间。
int ErasureCodeClay::minimum_to_repair(const set<int> &want_to_read,
				       const set<int> &available_chunks,
				       map<int, vector<pair<int, int>>> *minimum)
{
  // 前提是恰有一个目标，校验片先转为内部编号。
  int i = *want_to_read.begin();
  int lost_node_index = (i < k) ? i : i+nu;
  int rep_node_index = 0;

  // add all the nodes in lost node's y column.
  vector<pair<int, int>> sub_chunk_ind;
  // 由目标所在列和列内位置确定所有助手需要提供的平面。
  get_repair_subchunks(lost_node_index, sub_chunk_ind);
  // 规划依赖上游先确认至少有 d 个可用实际片。
  if ((available_chunks.size() >= (unsigned)d)) {
    // 优先纳入与目标配对的同列节点，跳过目标本身。
    for (int j = 0; j < q; j++) {
      if (j != lost_node_index%q) {
        rep_node_index = (lost_node_index/q)*q+j;
        // 数据节点可直接用内部编号发起读取。
        if (rep_node_index < k) {
          minimum->insert(make_pair(rep_node_index, sub_chunk_ind));
        // 校验节点转回实际编号，夹在两者之间的补零节点无需读取。
        } else if (rep_node_index >= k+nu) {
          minimum->insert(make_pair(rep_node_index-nu, sub_chunk_ind));
        }
      }
    }
    // 再按可用集合顺序从其余分片中挑选助手。
    for (auto chunk : available_chunks) {
      // 只需 d 个回包，达到数量就停止扩充。
      if (minimum->size() >= (unsigned)d) {
	break;
      }
      // 同列已入选的助手不能重复计数。
      if (!minimum->count(chunk)) {
	minimum->emplace(chunk, sub_chunk_ind);
      }
    }
  } else {
    // 助手不足在这里属于前置条件被破坏，会触发断言。
    dout(0) << "minimum_to_repair: shouldn't have come here" << dendl;
    ceph_assert(0);
  }
  // 返回前核对计划恰好覆盖 d 个不同的实际分片。
  ceph_assert(minimum->size() == (unsigned)d);
  return 0;
}

// 枚举第 y 位等于丢失节点行号的平面，并合并为连续区间。
void ErasureCodeClay::get_repair_subchunks(const int &lost_node,
					   vector<pair<int, int>> &repair_sub_chunks_ind)
{
  // 节点编号按列排列，商是列号，余数是列内行号。
  const int y_lost = lost_node / q;
  const int x_lost = lost_node % q;

  // 固定目标位后，低位的所有组合形成一段连续子块。
  const int seq_sc_count = pow_int(q, t-1-y_lost);
  // 高位的组合数决定这样的区间共有多少段。
  const int num_seq = pow_int(q, y_lost);

  // 从高位全零且目标位为丢失行号的平面开始。
  int index = x_lost * seq_sc_count;
  // 每段记录起始下标和数量，二者都以子块为单位。
  for (int ind_seq = 0; ind_seq < num_seq; ind_seq++) {
    repair_sub_chunks_ind.push_back(make_pair(index, seq_sc_count));
    // 跨过目标位的一整轮取值，保持下一段的目标位不变。
    index += q * seq_sc_count;
  }
}

// 用总平面数减去完全避开目标的平面数，避免重复计算交集。
int ErasureCodeClay::get_repair_sub_chunk_count(const set<int> &want_to_read)
{
  int weight_vector[t];
  std::fill(weight_vector, weight_vector + t, 0);
  // 按传入编号统计每列被目标占据的位置数。
  for (auto to_read : want_to_read) {
    weight_vector[to_read / q]++;
  }

  // 从空组合的一种选择开始，逐列乘入可避开的行数。
  int repair_subchunks_count = 1;
  for (int y = 0; y < t; y++) {
    repair_subchunks_count = repair_subchunks_count*(q-weight_vector[y]);
  }

  // 单目标只固定一位，因此需要整片的 q 分之一。
  return sub_chunk_no - repair_subchunks_count;
}

// 为保留的单片修复算法准备紧排输入和完整输出。
int ErasureCodeClay::repair(const set<int> &want_to_read,
			    const map<int, bufferlist> &chunks,
			    map<int, bufferlist> *repaired, int chunk_size)
{

  // 这里只接受一个目标和恰好 d 份助手数据。
  ceph_assert((want_to_read.size() == 1) && (chunks.size() == (unsigned)d));

  // 先求每个助手返回的子块数，用于反推子块字节数。
  int repair_sub_chunk_no = get_repair_sub_chunk_count(want_to_read);
  vector<pair<int, int>> repair_sub_chunks_ind;

  // 首个助手的回包长度必须能均分到这些子块。
  unsigned repair_blocksize = chunks.begin()->second.length();
  assert(repair_blocksize%repair_sub_chunk_no == 0);

  // 由每个子块的字节数推回填满全部平面所需的空间。
  unsigned sub_chunksize = repair_blocksize/repair_sub_chunk_no;
  unsigned chunksize = sub_chunk_no*sub_chunksize;

  // 用上层传入的完整片长校验紧排布局。
  ceph_assert(chunksize == (unsigned)chunk_size);

  map<int, bufferlist> recovered_data;
  map<int, bufferlist> helper_data;
  set<int> aloof_nodes;

  // 将实际分片分成提供数据的助手、未参与读取的节点和目标片。
  for (int i =  0; i < k + m; i++) {
    // included helper data only for d+nu nodes.
    // 已返回的片保留紧排数据，只有校验片需要移动编号。
    if (auto found = chunks.find(i); found != chunks.end()) { // i is a helper
      if (i<k) {
	helper_data[i] = found->second;
      } else {
	helper_data[i+nu] = found->second;
      }
    } else {
      // 未返回且无需输出的节点也没有输入，平面解码时同样计入擦除。
      if (i != *want_to_read.begin()) { // aloof node case.
        int aloof_node_id = (i < k) ? i: i+nu;
        aloof_nodes.insert(aloof_node_id);
      } else {
        // 为真正的目标分配整片空间，供各平面按原始偏移回填。
        bufferptr ptr(buffer::create_aligned(chunksize, SIMD_ALIGN));
	ptr.zero();
        int lost_node_id = (i < k) ? i : i+nu;
        // 对外按实际编号交付，内部按补齐后的编号共享这块空间。
        (*repaired)[i].push_back(ptr);
        recovered_data[lost_node_id] = (*repaired)[i];
        // 重算读取计划中的区间，用来定位助手回包内的子块。
        get_repair_subchunks(lost_node_id, repair_sub_chunks_ind);
      }
    }
  }

  // this is for shortened codes i.e., when nu > 0
  // 虚拟助手只需要与真实助手等长的紧排零数据。
  for (int i=k; i < k+nu; i++) {
    bufferptr ptr(buffer::create_aligned(repair_blocksize, SIMD_ALIGN));
    ptr.zero();
    helper_data[i].push_back(ptr);
  }

  // 三类节点合起来必须覆盖补齐后的全部位置。
  ceph_assert(helper_data.size()+aloof_nodes.size()+recovered_data.size() ==
	      (unsigned) q*t);

  // 将输入和输出一同交给逐平面修复，调用结束后结果已写入共享空间。
  int r = repair_one_lost_chunk(recovered_data, aloof_nodes,
				helper_data, repair_blocksize,
				repair_sub_chunks_ind);

  // clear buffers created for the purpose of shortening
  // 退出前释放虚拟助手，保留调用方持有的目标片。
  for (int i = k; i < k+nu; i++) {
    helper_data[i].clear();
  }

  return r;
}

// 在选中的平面上求解，再借同列助手恢复目标片的其余平面。
int ErasureCodeClay::repair_one_lost_chunk(map<int, bufferlist> &recovered_data,
					   set<int> &aloof_nodes,
					   map<int, bufferlist> &helper_data,
					   int repair_blocksize,
					   vector<pair<int,int>> &repair_sub_chunks_ind)
{
  // 单目标固定一个坐标，每个助手只提供全部平面的 q 分之一。
  unsigned repair_subchunks = (unsigned)sub_chunk_no / q;
  unsigned sub_chunksize = repair_blocksize / repair_subchunks;

  int z_vec[t];
  // 按交点数分组处理平面，另存原平面号到回包下标的映射。
  map<int, set<int> > ordered_planes;
  map<int, int> repair_plane_to_ind;
  int plane_ind = 0;

  // 为配对码中无需保留的另一个结果复用一块子块大小的空间。
  bufferptr buf(buffer::create_aligned(sub_chunksize, SIMD_ALIGN));
  bufferlist temp_buf;
  temp_buf.push_back(buf);

  // 按读取区间的先后展开，保证紧排下标对应回包顺序。
  for (auto [index,count] : repair_sub_chunks_ind) {
    for (int j = index; j < index + count; j++) {
      // 将原平面号展开，逐列判断选中的位置是否缺少输入。
      get_plane_vector(j, z_vec);
      int order = 0;
      // check across all erasures and aloof nodes
      // 选中的修复平面都经过丢失节点，至少贡献一个交点。
      for ([[maybe_unused]] auto& [node, bl] : recovered_data) {
        if (node % q == z_vec[node / q]) order++;
        (void)bl;  // silence -Wunused-variable
      }
      // 未参与读取的节点也影响先后次序，命中时另外加一。
      for (auto node : aloof_nodes) {
        if (node % q == z_vec[node / q]) order++;
      }
      // 分组只改变处理顺序，不改变助手缓冲区内的排列。
      ceph_assert(order > 0);
      ordered_planes[order].insert(j);
      // to keep track of a sub chunk within helper buffer received
      // 保存紧排下标，后续乘子块字节数才是回包偏移。
      repair_plane_to_ind[j] = plane_ind;
      plane_ind++;
    }
  }
  // 所有区间展开后必须恰好覆盖预计的修复平面数。
  assert((unsigned)plane_ind == repair_subchunks);

  // 解耦缓存按原平面号寻址，因此每个节点需要完整片长。
  for (int i = 0; i < q*t; i++) {
    // 仅为空槽分配，已有空间按原大小复用。
    if (U_buf[i].length() == 0) {
      bufferptr buf(buffer::create_aligned(sub_chunk_no*sub_chunksize, SIMD_ALIGN));
      buf.zero();
      U_buf[i].push_back(std::move(buf));
    }
  }

  int lost_chunk = 0;
  int count = 0;
  // 从输出表提取唯一目标的内部编号。
  for ([[maybe_unused]] auto& [node, bl] : recovered_data) {
    lost_chunk = node;
    count++;
    (void)bl;  // silence -Wunused-variable
  }
  // 多个目标无法共用下面这套同列配对关系。
  ceph_assert(count == 1);

  set<int> erasures;
  // 整个目标列都作为平面码的未知量，同列助手的数据留给配对恢复。
  for (int i = 0; i < q; i++) {
    erasures.insert(lost_chunk - lost_chunk % q + i);
  }
  // 未提供数据的其他节点也必须由平面码求解。
  for (auto node : aloof_nodes) {
    erasures.insert(node);
  }

  // 从一个交点开始逐组处理，遇到首个缺失的级别即停止。
  for (int order = 1; ;order++) {
    if (ordered_planes.count(order) == 0) {
      break;
    }
    // 同组内按原平面号访问，重新展开当前平面的列坐标。
    for (auto z : ordered_planes[order]) {
      get_plane_vector(z, z_vec);

      // 逐列检查每个位置，先为平面码凑齐已知的解耦输入。
      for (int y = 0; y < t; y++) {
	for (int x = 0; x < q; x++) {
	  int node_xy = y*q + x;
	  map<int, bufferlist> known_subchunks;
	  map<int, bufferlist> pftsubchunks;
	  set<int> pft_erasures;
	  // 只从擦除集合之外的助手提取已知值。
	  if (erasures.count(node_xy) == 0) {
	    assert(helper_data.count(node_xy) > 0);
	    // 交换当前行与平面的第 y 位，得到配对平面和同列配对节点。
	    int z_sw = z + (x - z_vec[y])*pow_int(q,t-1-y);
	    int node_sw = y*q + z_vec[y];
	    int i0 = 0, i1 = 1, i2 = 2, i3 = 3;
	    // 两端按行号确定配对码槽位，反向访问时两组下标都要翻转。
	    if (z_vec[y] > x) {
	      i0 = 1;
	      i1 = 0;
	      i2 = 3;
	      i3 = 2;
	    }
	    // 配对节点没有回包时，利用较低交点级别已恢复的配对解耦值。
	    if (aloof_nodes.count(node_sw) > 0) {
	      assert(repair_plane_to_ind.count(z) > 0);
	      assert(repair_plane_to_ind.count(z_sw) > 0);
	      // 本轮只需保留当前端的解耦值，直接写入对应的缓存切片。
	      pft_erasures.insert(i2);
	      // 助手数据按紧排下标取，配对缓存按原平面号取。
	      known_subchunks[i0].substr_of(helper_data[node_xy], repair_plane_to_ind[z]*sub_chunksize, sub_chunksize);
	      known_subchunks[i3].substr_of(U_buf[node_sw], z_sw*sub_chunksize, sub_chunksize);
	      pftsubchunks[i0] = known_subchunks[i0];
	      // 缺少的另一耦合值放入临时空间，不作为本轮结果。
	      pftsubchunks[i1] = temp_buf;
	      pftsubchunks[i2].substr_of(U_buf[node_xy], z*sub_chunksize, sub_chunksize);
	      pftsubchunks[i3] = known_subchunks[i3];
	      // 目标切片必须保持连续且指向原缓存，其余槽位可重新对齐。
	      for (auto& [idx, bl] : pftsubchunks) {
		if (pft_erasures.count(idx)) {
		  // written in place, see decode_uncoupled()
		  ceph_assert(bl.is_contiguous());
		} else {
		  // helper data comes straight from the read reply and may be
		  // misaligned; inputs can safely be copied
		  bl.rebuild_aligned(SIMD_ALIGN);
		}
	      }
	      // 用当前耦合值与配对解耦值求出当前解耦值。
	      pft.erasure_code->decode_chunks(pft_erasures, known_subchunks, &pftsubchunks);
	    } else {
	      // 配对端参与了读取，必须能从助手表取到其数据。
	      ceph_assert(helper_data.count(node_sw) > 0);
	      ceph_assert(repair_plane_to_ind.count(z) > 0);
	      // 非自配对时需要取两个不同平面的回包切片。
	      if (z_vec[y] != x){
		pft_erasures.insert(i2);
		ceph_assert(repair_plane_to_ind.count(z_sw) > 0);
		// 两端都使用紧排下标，不能按原平面号直接访问回包。
		known_subchunks[i0].substr_of(helper_data[node_xy], repair_plane_to_ind[z]*sub_chunksize, sub_chunksize);
		known_subchunks[i1].substr_of(helper_data[node_sw], repair_plane_to_ind[z_sw]*sub_chunksize, sub_chunksize);
		pftsubchunks[i0] = known_subchunks[i0];
		pftsubchunks[i1] = known_subchunks[i1];
		// 只将当前端写回解耦缓存，另一端的输出暂存。
		pftsubchunks[i2].substr_of(U_buf[node_xy], z*sub_chunksize, sub_chunksize);
		pftsubchunks[i3].substr_of(temp_buf, 0, sub_chunksize);
		// 检查原地输出的连续性，对可能来自网络的输入重新对齐。
		for (auto& [idx, bl] : pftsubchunks) {
		  if (pft_erasures.count(idx)) {
		    // written in place, see decode_uncoupled()
		    ceph_assert(bl.is_contiguous());
		  } else {
		    // helper data comes straight from the read reply and may be
		    // misaligned; inputs can safely be copied
		    bl.rebuild_aligned(SIMD_ALIGN);
		  }
		}
		// 由两端的耦合值解出本轮平面所需的解耦值。
		pft.erasure_code->decode_chunks(pft_erasures, known_subchunks, &pftsubchunks);
	      } else {
		// 自配对位置的两种表示相同，只需把紧排数据拷回原平面偏移。
		char* uncoupled_chunk = U_buf[node_xy].c_str();
		char* coupled_chunk = helper_data[node_xy].c_str();
		memcpy(&uncoupled_chunk[z*sub_chunksize],
		       &coupled_chunk[repair_plane_to_ind[z]*sub_chunksize],
		       sub_chunksize);
	      }
	    }
	  }
	} // x
      } // y
      // 目标列与未读节点合计不得超过平面码的纠删能力。
      ceph_assert(erasures.size() <= (unsigned)m);
      // 先在本平面补齐所有未知的解耦值，再恢复目标片的耦合值。
      decode_uncoupled(erasures, z, sub_chunksize);

      // 逐个查看求出的节点，区分目标自身和可提供配对输入的同列助手。
      for (auto i : erasures) {
	int x = i % q;
	int y = i / q;
	// 根据本平面选中的行确定目标端和它对应的写回平面。
	int node_sw = y*q+z_vec[y];
	int z_sw = z + (x - z_vec[y]) * pow_int(q,t-1-y);
	set<int> pft_erasures;
	map<int, bufferlist> known_subchunks;
	map<int, bufferlist> pftsubchunks;
	int i0 = 0, i1 = 1, i2 = 2, i3 = 3;
	// 保持与提取输入时相同的配对码槽位顺序。
	if (z_vec[y] > x) {
	  i0 = 1;
	  i1 = 0;
	  i2 = 3;
	  i3 = 2;
	}
	// make sure it is not an aloof node before you retrieve repaired_data
	// 未读节点的中间值只供后续平面使用，无需向调用方输出。
	if (aloof_nodes.count(i) == 0) {
	  // 目标自身命中当前平面，直接复制刚解出的子块。
	  if (x == z_vec[y]) { // hole-dot pair (type 0)
	    char* coupled_chunk = recovered_data[i].c_str();
	    char* uncoupled_chunk = U_buf[i].c_str();
	    memcpy(&coupled_chunk[z*sub_chunksize],
		   &uncoupled_chunk[z*sub_chunksize],
		   sub_chunksize);
	  } else {
	    // 其他位置必须是目标同列的助手，交换坐标后正好指向目标。
	    ceph_assert(y == lost_chunk / q);
	    ceph_assert(node_sw == lost_chunk);
	    ceph_assert(helper_data.count(i) > 0);
	    // 以助手的耦合值和刚恢复的解耦值为输入，要求解配对端。
	    pft_erasures.insert(i1);
	    known_subchunks[i0].substr_of(helper_data[i], repair_plane_to_ind[z]*sub_chunksize, sub_chunksize);
	    known_subchunks[i2].substr_of(U_buf[i], z*sub_chunksize, sub_chunksize);

	    pftsubchunks[i0] = known_subchunks[i0];
	    // 直接定位到目标完整片中的交换平面，补回助手未传的部分。
	    pftsubchunks[i1].substr_of(recovered_data[node_sw], z_sw*sub_chunksize, sub_chunksize);
	    pftsubchunks[i2] = known_subchunks[i2];
	    pftsubchunks[i3] = temp_buf;
	    // 输出若被重新分配就无法写回目标片，因此只允许重排其他槽位。
	    for (auto& [idx, bl] : pftsubchunks) {
	      if (pft_erasures.count(idx)) {
	        // written in place, see decode_uncoupled()
	        ceph_assert(bl.is_contiguous());
	      } else {
	        // helper data comes straight from the read reply and may be
	        // misaligned; inputs can safely be copied
	        bl.rebuild_aligned(SIMD_ALIGN);
	      }
	    }
	    // 配对码将缺失的耦合值写到目标端，此处未检查子码返回值。
	    pft.erasure_code->decode_chunks(pft_erasures, known_subchunks, &pftsubchunks);
	  }
	}
      } // recover all erasures
    } // planes of particular order
  } // order

  // 循环结束固定返回零，内部标量码的错误没有经此接口上报。
  return 0;
}


// 把生成校验和恢复缺片统一为分层求解，先解耦再还原存储格式。
int ErasureCodeClay::decode_layered(set<int> &erased_chunks,
                                    map<int, bufferlist> *chunks)
{
  int num_erasures = erased_chunks.size();

  // 按第零片的字节数计算平面跨度，所有子块必须等长。
  int size = (*chunks)[0].length();
  ceph_assert(size%sub_chunk_no == 0);
  int sc_size = size / sub_chunk_no;

  // 目标全部可用时基类已直接返回，这里至少要有一个待求位置。
  ceph_assert(num_erasures > 0);

  // 缺片少于 m 时再选校验位置重算，使每个平面恰有 k+nu 个已知值。
  for (int i = k+nu; (num_erasures < m) && (i < q*t); i++) {
    // 只对新加入的校验位置加一，避免重复计算原本就缺失的片。
    if ([[maybe_unused]] auto [it, added] = erased_chunks.emplace(i); added) {
      num_erasures++;
      (void)it;  // silence -Wunused-variable
    }
  }
  // 若初始缺片超过 m，此处会触发断言，读规划须先确认可解码。
  ceph_assert(num_erasures == m);

  // 只有含擦除的列能贡献交点，据此限定最高处理级别。
  int max_iscore = get_max_iscore(erased_chunks);
  int order[sub_chunk_no];
  int z_vec[t];
  // 每个内部节点都需要一整片空间保存跨平面使用的解耦值。
  for (int i = 0; i < q*t; i++) {
    // 仅首次分配并清零，后续调用复用缓存且不按新片长调整容量。
    if (U_buf[i].length() == 0) {
      bufferptr buf(buffer::create_aligned(size, SIMD_ALIGN));
      buf.zero();
      U_buf[i].push_back(std::move(buf));
    }
  }

  // 统计各平面命中的擦除位置数，作为两轮遍历共用的顺序。
  set_planes_sequential_decoding_order(order, erased_chunks);

  // 先处理交点少的平面，使后续平面可以引用已经恢复的耦合值。
  for (int iscore = 0; iscore <= max_iscore; iscore++) {
   for (int z = 0; z < sub_chunk_no; z++) {
      // 第一遍只求当前级别的解耦值，暂不回填双端缺失的配对。
      if (order[z] == iscore) {
        // 平面解码直接写入缓存，这里没有收集其返回码。
        decode_erasures(erased_chunks, z, chunks, sc_size);
      }
    }

    // 第二遍再回填耦合值，此时同级配对平面的解耦值均已就绪。
    for (int z = 0; z < sub_chunk_no; z++) {
      if (order[z] == iscore) {
	// 展开平面号，逐个定位本级需要回填的节点。
	get_plane_vector(z, z_vec);
        for (auto node_xy : erased_chunks) {
          int x = node_xy % q;
          int y = node_xy / q;
	  // 同列中由当前平面选中的行就是交换后的配对端。
	  int node_sw = y*q+z_vec[y];
          // 行号不同才需要跨平面变换。
          if (z_vec[y] != x) {
            // 另一端仍可读时，结合其耦合值与本端解耦值恢复单端。
            if (erased_chunks.count(node_sw) == 0) {
	      recover_type1_erasure(chunks, x, y, z, z_vec, sc_size);
	    // 两端都缺失时只由行号较大的一侧发起，避免同一对被写两次。
	    } else if (z_vec[y] < x){
              ceph_assert(erased_chunks.count(node_sw) > 0);
              ceph_assert(z_vec[y] != x);
              // 交换前后都命中一个擦除位置，可同时使用本级两个平面的结果。
              get_coupled_from_uncoupled(chunks, x, y, z, z_vec, sc_size);
	    }
	  } else {
	    // 行号等于该列数字时与自身配对，解耦值就是应存的字节。
	    char* C = (*chunks)[node_xy].c_str();
            char* U = U_buf[node_xy].c_str();
            memcpy(&C[z*sc_size], &U[z*sc_size], sc_size);
          }
        }
      }
    } // plane
  } // iscore, order

  // 走完所有级别即返回零，无法据此判断每次标量码调用的状态。
  return 0;
}

// 准备当前平面所有已知节点的解耦值，再求解缺失节点。
int ErasureCodeClay::decode_erasures(const set<int>& erased_chunks, int z,
				     map<int, bufferlist>* chunks, int sc_size)
{
  int z_vec[t];

  // 取出每列的选中行，供逐节点寻找配对端。
  get_plane_vector(z, z_vec);

  // 遍历所有行列组合，节点在片表中按列连续编号。
  for (int x = 0; x < q; x++) {
    for (int y = 0; y < t; y++) {
      int node_xy = q*y+x;
      int node_sw = q*y+z_vec[y];
      // 擦除位置交给平面码求解，只转换其余节点。
      if (erased_chunks.count(node_xy) == 0) {
	// 从行号较大的一端发起变换，一次就能填入配对双方的缓存。
	if (z_vec[y] < x) {
	  get_uncoupled_from_coupled(chunks, x, y, z, z_vec, sc_size);
	// 自配对位置无需调用标量码，按相同的片内偏移复制。
	} else if (z_vec[y] == x) {
	  char* uncoupled_chunk = U_buf[node_xy].c_str();
	  char* coupled_chunk = (*chunks)[node_xy].c_str();
          memcpy(&uncoupled_chunk[z*sc_size], &coupled_chunk[z*sc_size], sc_size);
        } else {
          // 若较大的一端缺失，它不会发起变换，当前端须用低一级已恢复的数据补做。
          if (erased_chunks.count(node_sw) > 0) {
            get_uncoupled_from_coupled(chunks, x, y, z, z_vec, sc_size);
          }
        }
      }
    }
  }
  // 将准备好的缓存切片交给平面码，恢复本平面的未知量。
  return decode_uncoupled(erased_chunks, z, sc_size);
}

// 以同一平面在所有节点上的子块组成一组标量码输入输出。
int ErasureCodeClay::decode_uncoupled(const set<int>& erased_chunks, int z, int sc_size)
{
  map<int, bufferlist> known_subchunks;
  map<int, bufferlist> all_subchunks;

  // 内部节点编号同时也是标量码的分片编号。
  for (int i = 0; i < q*t; i++) {
    // 已知切片同时放入输入表和完整工作表。
    if (erased_chunks.count(i) == 0) {
      known_subchunks[i].substr_of(U_buf[i], z*sc_size, sc_size);
      all_subchunks[i] = known_subchunks[i];
    } else {
      // 擦除位置只在工作表中提供可写视图，不能当作已知输入。
      all_subchunks[i].substr_of(U_buf[i], z*sc_size, sc_size);
    }
  }
  // The erased sub-chunks are views into U_buf that the scalar MDS decode
  // writes in place, so they must not be moved. A sub-chunk is only aligned
  // to sc_size, which can be smaller than SIMD_ALIGN (32 bytes for k=12 m=4
  // d=15); realigning such a view silently copies it and the decoded data is
  // lost.
  // 核对每个输出切片连续，避免复制后结果脱离原缓存。
  for (auto e : erased_chunks) {
    ceph_assert(all_subchunks[e].is_contiguous());
  }

  // 让平面码直接回填 U_buf，这里丢弃子码返回值并固定返回零。
  mds.erasure_code->decode_chunks(erased_chunks, known_subchunks, &all_subchunks);
  return 0;
}

// 按平面计算交点数，零交点的平面可以最先解码。
void ErasureCodeClay::set_planes_sequential_decoding_order(int* order, set<int>& erasures) {
  int z_vec[t];
  // 每个平面独立计分，展开坐标后从零开始累计。
  for (int z = 0; z < sub_chunk_no; z++) {
    get_plane_vector(z,z_vec);
    order[z] = 0;
    // 仅当擦除节点的行号等于该列选中的行号时才贡献一分。
    for (auto i : erasures) {
      if (i % q == z_vec[i / q]) {
	order[z] = order[z] + 1;
      }
    }
  }
}

// 配对中仅本端缺失时，用另一端的存储值与本端解耦值恢复本端。
void ErasureCodeClay::recover_type1_erasure(map<int, bufferlist>* chunks,
					    int x, int y, int z,
					    int* z_vec, int sc_size)
{
  set<int> erased_chunks;

  // 先确定当前节点与同列配对节点，再只替换平面号的第 y 位。
  int node_xy = y*q+x;
  int node_sw = y*q+z_vec[y];
  int z_sw = z + (x - z_vec[y]) * pow_int(q,t-1-y);

  map<int, bufferlist> known_subchunks;
  map<int, bufferlist> pftsubchunks;
  // 另一个解耦结果无需保留，用临时子块接收。
  bufferptr ptr(buffer::create_aligned(sc_size, SIMD_ALIGN));
  ptr.zero();

  // 默认前两槽是耦合值，后两槽是对应的解耦值。
  int i0 = 0, i1 = 1, i2 = 2, i3 = 3;
  // 当前行号较小时同时互换两组槽位，使较大行始终排在前面。
  if (z_vec[y] > x) {
    i0 = 1;
    i1 = 0;
    i2 = 3;
    i3 = 2;
  }

  // 只请求缺失的本端耦合值，输出视图直接指向实际分片。
  erased_chunks.insert(i0);
  pftsubchunks[i0].substr_of((*chunks)[node_xy], z * sc_size, sc_size);
  // 两个已知值分别取自交换平面的对端和当前平面的本端。
  known_subchunks[i1].substr_of((*chunks)[node_sw], z_sw * sc_size, sc_size);
  known_subchunks[i2].substr_of(U_buf[node_xy], z * sc_size, sc_size);
  pftsubchunks[i1] = known_subchunks[i1];
  pftsubchunks[i2] = known_subchunks[i2];
  // 以临时空间补全四槽工作表，避免改写其他平面的缓存。
  pftsubchunks[i3].push_back(ptr);

  // 确认写入不会因切片不连续而脱离分片缓冲区。
  for (auto e : erased_chunks) {
    // written in place, see decode_uncoupled()
    ceph_assert(pftsubchunks[e].is_contiguous());
  }

  // 配对码在原位置写回本端耦合值，调用方不接收子码状态。
  pft.erasure_code->decode_chunks(erased_chunks, known_subchunks, &pftsubchunks);
}

// 配对两端都缺失时，从同一级别已求出的两个解耦值恢复存储数据。
void ErasureCodeClay::get_coupled_from_uncoupled(map<int, bufferlist>* chunks,
						 int x, int y, int z,
						 int* z_vec, int sc_size)
{
  // 前两个槽位代表需要同时回填的耦合值。
  set<int> erased_chunks = {0, 1};

  // 交换行号与平面坐标，确定另一端的节点和片内位置。
  int node_xy = y*q+x;
  int node_sw = y*q+z_vec[y];
  int z_sw = z + (x - z_vec[y]) * pow_int(q,t-1-y);

  // 调用方只从较大行发起，因此这里可以使用固定槽位顺序。
  ceph_assert(z_vec[y] < x);
  map<int, bufferlist> uncoupled_subchunks;
  // 槽二取当前平面，槽三取交换平面，两者已在本级第一遍求出。
  uncoupled_subchunks[2].substr_of(U_buf[node_xy], z * sc_size, sc_size);
  uncoupled_subchunks[3].substr_of(U_buf[node_sw], z_sw * sc_size, sc_size);

  map<int, bufferlist> pftsubchunks;
  // 两个目标分别引用各自分片中的对应平面。
  pftsubchunks[0].substr_of((*chunks)[node_xy], z * sc_size, sc_size);
  pftsubchunks[1].substr_of((*chunks)[node_sw], z_sw * sc_size, sc_size);
  pftsubchunks[2] = uncoupled_subchunks[2];
  pftsubchunks[3] = uncoupled_subchunks[3];

  // 两个输出都须原地写入，任一切片不连续都会触发断言。
  for (auto e : erased_chunks) {
    // written in place, see decode_uncoupled()
    ceph_assert(pftsubchunks[e].is_contiguous());
  }
  // 用后两槽恢复前两槽，两个分片分别接收本端的耦合值。
  pft.erasure_code->decode_chunks(erased_chunks, uncoupled_subchunks, &pftsubchunks);
}

// 将成对的存储子块变换为平面码可以独立使用的两个解耦值。
void ErasureCodeClay::get_uncoupled_from_coupled(map<int, bufferlist>* chunks,
						 int x, int y, int z,
						 int* z_vec, int sc_size)
{
  // 后两槽是待求的解耦值，前两槽提供耦合输入。
  set<int> erased_chunks = {2, 3};

  // 配对只改变同列的行号及平面号中该列的数字。
  int node_xy = y*q+x;
  int node_sw = y*q+z_vec[y];
  int z_sw = z + (x - z_vec[y]) * pow_int(q,t-1-y);

  int i0 = 0, i1 = 1, i2 = 2, i3 = 3;
  // 若从较小行进入，交换两组下标以保持输入与输出一一对应。
  if (z_vec[y] > x) {
    i0 = 1;
    i1 = 0;
    i2 = 3;
    i3 = 2;
  }
  map<int, bufferlist> coupled_subchunks;
  // 当前节点取本平面，配对节点取交换后的平面。
  coupled_subchunks[i0].substr_of((*chunks)[node_xy], z * sc_size, sc_size);
  coupled_subchunks[i1].substr_of((*chunks)[node_sw], z_sw * sc_size, sc_size);

  map<int, bufferlist> pftsubchunks;
  // 保持耦合输入的槽位顺序，后两槽直接引用各自的解耦缓存。
  pftsubchunks[0] = coupled_subchunks[0];
  pftsubchunks[1] = coupled_subchunks[1];
  pftsubchunks[i2].substr_of(U_buf[node_xy], z * sc_size, sc_size);
  pftsubchunks[i3].substr_of(U_buf[node_sw], z_sw * sc_size, sc_size);
  // 两个输出视图都要保留原地址，供平面解码继续读取。
  for (auto e : erased_chunks) {
    // written in place, see decode_uncoupled()
    ceph_assert(pftsubchunks[e].is_contiguous());
  }
  // 一次变换写出双方的解耦值，另一端可跳过重复计算。
  pft.erasure_code->decode_chunks(erased_chunks, coupled_subchunks, &pftsubchunks);
}

// 一个平面每列只选一行，因此最大交点数等于含擦除的列数。
int ErasureCodeClay::get_max_iscore(set<int>& erased_chunks)
{
  int weight_vec[t];
  int iscore = 0;
  // 用每列一个标记记录该列是否已经计入上限。
  memset(weight_vec, 0, sizeof(int)*t);

  // 同列有多个擦除节点时只在首次遇到时计数。
  for (auto i : erased_chunks) {
    if (weight_vec[i / q] == 0) {
      weight_vec[i / q] = 1;
      iscore++;
    }
  }
  return iscore;
}

// 将线性子块下标转换为按列排列的平面坐标。
void ErasureCodeClay::get_plane_vector(int z, int* z_vec)
{
  // 从最低位向前填满 t 列，高位不足时自然补零。
  for (int i = 0; i < t; i++) {
    z_vec[t-1-i] = z % q;
    // 去掉刚取出的余数再除以 q，下一轮提取更高一位。
    z = (z - z_vec[t-1-i]) / q;
  }
}

END_IGNORE_DEPRECATED
