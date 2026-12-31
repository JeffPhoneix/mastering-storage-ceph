// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-

#include <errno.h>
#include "common/ceph_context.h"
#include "global/global_context.h"
#include "include/encoding.h"
#include "ECUtilL.h"

using namespace std;
using ceph::bufferlist;
using ceph::ErasureCodeInterfaceRef;
using ceph::Formatter;

namespace ECLegacy {
  // 把逻辑请求扩到完整条带后，返回各分片共用的读取范围。
  std::pair<uint64_t, uint64_t> ECUtilL::stripe_info_t::chunk_aligned_offset_len_to_chunk(
    std::pair<uint64_t, uint64_t> in) const {
    // 先连同首条带被跳过的前缀一起计算覆盖长度。
    pair<uint64_t, uint64_t> tmp = offset_len_to_stripe_bounds(in);
    // 起点和长度分别换算到单片字节坐标。
    return std::make_pair(
      chunk_aligned_logical_offset_to_chunk_offset(tmp.first),
      chunk_aligned_logical_size_to_chunk_size(tmp.second));
  }

  // 普通读逐条带调用插件，将所需数据按返回顺序接到同一条输出链。
  int ECUtilL::decode(
    const stripe_info_t &sinfo,
    ErasureCodeInterfaceRef &ec_impl,
    const set<int> want_to_read,
    map<int, bufferlist> &to_decode,
    bufferlist *out)
  {
    // 至少要有一片输入才能确定单片读取长度。
    ceph_assert(to_decode.size());

    // 取第一片为基准，每轮必须能从中切出一个完整块。
    uint64_t total_data_size = to_decode.begin()->second.length();
    ceph_assert(total_data_size % sinfo.get_chunk_size() == 0);

    // 输出由调用方提供且必须为空，避免混入上次读取结果。
    ceph_assert(out);
    ceph_assert(out->length() == 0);

    // 所有参与片都要覆盖相同数量的条带。
    for (map<int, bufferlist>::iterator i = to_decode.begin();
         i != to_decode.end();
         ++i) {
      ceph_assert(i->second.length() == total_data_size);
         }

    // 有分片但没有字节时直接成功，无需调用插件。
    if (total_data_size == 0)
      return 0;

    // 单片偏移每次前进一块，对应对象中的下一条带。
    for (uint64_t i = 0; i < total_data_size; i += sinfo.get_chunk_size()) {
      map<int, bufferlist> chunks;
      // 从所有输入片截取同一条带，沿用原分片号交给插件。
      for (map<int, bufferlist>::iterator j = to_decode.begin();
           j != to_decode.end();
           ++j) {
        chunks[j->first].substr_of(j->second, i, sinfo.get_chunk_size());
           }
      // 插件把本条带所需数据拼入独立的临时链。
      bufferlist bl;
IGNORE_DEPRECATED
      int r = ec_impl->decode_concat(want_to_read, chunks, &bl);
END_IGNORE_DEPRECATED
      // 插件失败触发断言，此处没有返回错误供调用方重试的分支。
      ceph_assert(r == 0);
      // 结果应由完整块组成，首尾裁剪留给上层。
      ceph_assert(bl.length() % sinfo.get_chunk_size() == 0);
      // 将本轮结果移交给输出链，保留条带先后顺序。
      out->claim_append(bl);
    }
    return 0;
  }

  // 修复时按目标分片重建，输入可以只包含插件要求的子块。
  int ECUtilL::decode(
    const stripe_info_t &sinfo,
    ErasureCodeInterfaceRef &ec_impl,
    map<int, bufferlist> &to_decode,
    map<int, bufferlist*> &out) {

    // 缺少全部来源违反修复调用前提。
    ceph_assert(to_decode.size());

    // 任一来源长度为零就直接成功返回，尚未改动目标缓冲区。
    for (auto &&i : to_decode) {
      if(i.second.length() == 0)
        return 0;
    }

    // 从输出表收集需要恢复的分片号。
    set<int> need;
    for (map<int, bufferlist*>::iterator i = out.begin();
         i != out.end();
         ++i) {
      // 每个目标都须指向调用者准备好的空缓冲区。
      ceph_assert(i->second);
      ceph_assert(i->second->length() == 0);
      need.insert(i->first);
         }

    // 以实际返回的分片号构造插件可用集合。
    set<int> avail;
    for (auto &&i : to_decode) {
      ceph_assert(i.second.length() != 0);
      avail.insert(i.first);
    }

    // 让插件按目标和可用片列出每片所需的子块段。
    map<int, vector<pair<int, int>>> min;
IGNORE_DEPRECATED
    int r = ec_impl->minimum_to_decode(need, avail, &min);
END_IGNORE_DEPRECATED
    // 此处假定来源已能满足修复要求，选择失败触发断言。
    ceph_assert(r == 0);

    // 尚未找到被选中的来源时，待恢复条带数为零。
    int chunks_count = 0;
    // 每个来源在一条带中实际提供的修复字节数可以小于整块。
    int repair_data_per_chunk = 0;
    // 用完整块大小除以插件的子块数得到子块字节数。
    int subchunk_size = sinfo.get_chunk_size()/ec_impl->get_sub_chunk_count();

    // 寻找第一个被插件选中的输入片作为切分基准。
    for (auto &&i : to_decode) {
      auto found = min.find(i.first);
      // 未入选的来源不参与步长推算。
      if (found != min.end()) {
        int repair_subchunk_count = 0;
        // 每段第二项是子块数量，累加后才是本轮输入总量。
        for (auto& subchunks : min[i.first]) {
          repair_subchunk_count += subchunks.second;
        }
        // 把子块数换成字节步长，后续所有来源共用此值。
        repair_data_per_chunk = repair_subchunk_count * subchunk_size;
        // 由该片返回的总字节数反推可切出的条带数。
        chunks_count = (int)i.second.length() / repair_data_per_chunk;
        break;
      }
    }

    // 逐条带恢复，每轮给每个目标追加一个完整块。
    for (int i = 0; i < chunks_count; i++) {
      map<int, bufferlist> chunks;
      // 按相同步长从各来源切出本轮的紧凑修复数据。
      for (auto j = to_decode.begin();
           j != to_decode.end();
           ++j) {
        chunks[j->first].substr_of(j->second,
                                   i*repair_data_per_chunk,
                                   repair_data_per_chunk);
           }
      // 通知插件按完整块大小生成各目标，即使输入只含部分子块。
      map<int, bufferlist> out_bls;
  IGNORE_DEPRECATED
      r = ec_impl->decode(need, chunks, &out_bls, sinfo.get_chunk_size());
  END_IGNORE_DEPRECATED
      // 解码失败按断言处理，不会继续追加这一轮结果。
      ceph_assert(r == 0);
      // 逐一确认目标存在且大小正确后才移交缓冲区。
      for (auto j = out.begin(); j != out.end(); ++j) {
        ceph_assert(out_bls.count(j->first));
        ceph_assert(out_bls[j->first].length() == sinfo.get_chunk_size());
        // 同一目标的不同条带沿单片偏移顺序拼接。
        j->second->claim_append(out_bls[j->first]);
      }
    }
    // 校验每个目标最终都覆盖全部已处理条带。
    for (auto &&i : out) {
      ceph_assert(i.second->length() == chunks_count * sinfo.get_chunk_size());
    }
    return 0;
  }

  // 将逻辑数据逐条带编码，按目标分片累计写入内容。
  int ECUtilL::encode(
    const stripe_info_t &sinfo,
    ErasureCodeInterfaceRef &ec_impl,
    bufferlist &in,
    const set<int> &want,
    map<int, bufferlist> *out) {

    uint64_t logical_size = in.length();

    // 调用者负责补齐尾条带并准备空的输出表。
    ceph_assert(logical_size % sinfo.get_stripe_width() == 0);
    ceph_assert(out);
    ceph_assert(out->empty());

    // 空输入不生成任何分片条目。
    if (logical_size == 0)
      return 0;

    // 每轮只给插件传入一个完整逻辑条带。
    for (uint64_t i = 0; i < logical_size; i += sinfo.get_stripe_width()) {
      map<int, bufferlist> encoded;
      bufferlist buf;
      // 切出本条带，按调用者指定的分片集合编码。
      buf.substr_of(in, i, sinfo.get_stripe_width());
IGNORE_DEPRECATED
      int r = ec_impl->encode(want, buf, &encoded);
END_IGNORE_DEPRECATED
      // 插件出错触发断言，前面条带的追加没有回滚步骤。
      ceph_assert(r == 0);
      // 遍历本轮实际生成的分片，按编号归入各自输出链。
      for (map<int, bufferlist>::iterator i = encoded.begin();
           i != encoded.end();
           ++i) {
        // 每片每轮必须恰好贡献一块。
        ceph_assert(i->second.length() == sinfo.get_chunk_size());
        (*out)[i->first].claim_append(i->second);
           }
    }

    // 将各片累计长度反算回逻辑长度，检查是否漏掉条带。
    for (map<int, bufferlist>::iterator i = out->begin();
         i != out->end();
         ++i) {
      ceph_assert(i->second.length() % sinfo.get_chunk_size() == 0);
      ceph_assert(
        sinfo.aligned_chunk_offset_to_logical_offset(i->second.length()) ==
        logical_size);
         }
    return 0;
  }

  // 按旧单片末尾追加等长数据，延续每片各自的校验状态。
  void ECUtilL::HashInfo::append(uint64_t old_size,
                                map<int, bufferlist> &to_append) {
    // 旧长度必须匹配当前记录，防止从错误位置续算。
    ceph_assert(old_size == total_chunk_size);
    // 以非空追加表的首片长度作为本次增长量。
    uint64_t size_to_append = to_append.begin()->second.length();
    // 未启用累计校验时仅推进长度。
    if (has_chunk_hash()) {
      // 有校验时本轮必须覆盖所有校验槽。
      ceph_assert(to_append.size() == cumulative_shard_hashes.size());
      // 每片使用自己的上轮校验值，不能跨片串联。
      for (map<int, bufferlist>::iterator i = to_append.begin();
           i != to_append.end();
           ++i) {
        // 校验等长约束和分片下标后再访问校验槽。
        ceph_assert(size_to_append == i->second.length());
        ceph_assert((unsigned)i->first < cumulative_shard_hashes.size());
        // 以上一轮结果为种子，只计算新增字节的 CRC32C。
        uint32_t new_hash = i->second.crc32c(cumulative_shard_hashes[i->first]);
        cumulative_shard_hashes[i->first] = new_hash;
           }
    }
    // 所有分片共用同一个长度，整批只增加一次。
    total_chunk_size += size_to_append;
  }

  // 将兼容属性写为版本一，预计长度不进入持久化格式。
  void ECUtilL::HashInfo::encode(bufferlist &bl) const
  {
    ENCODE_START(1, 1, bl);
    // 按单片长度、校验向量的顺序编码。
    encode(total_chunk_size, bl);
    encode(cumulative_shard_hashes, bl);
    ENCODE_FINISH(bl);
  }

  // 按属性版本恢复单片长度及各片校验。
  void ECUtilL::HashInfo::decode(bufferlist::const_iterator &bl)
  {
    DECODE_START(1, bl);
    decode(total_chunk_size, bl);
    decode(cumulative_shard_hashes, bl);
    // 磁盘中没有在途状态，从已读出的长度开始预测。
    projected_total_chunk_size = total_chunk_size;
    DECODE_FINISH(bl);
  }

  void ECUtilL::HashInfo::dump(Formatter *f) const
  {
    f->dump_unsigned("total_chunk_size", total_chunk_size);
    f->open_array_section("cumulative_shard_hashes");
    for (unsigned i = 0; i != cumulative_shard_hashes.size(); ++i) {
      f->open_object_section("hash");
      f->dump_unsigned("shard", i);
      f->dump_unsigned("hash", cumulative_shard_hashes[i]);
      f->close_section();
    }
    f->close_section();
  }

  namespace ECUtilL {
  std::ostream& operator<<(std::ostream& out, const HashInfo& hi)
  {
    ostringstream hashes;
    for (auto hash: hi.cumulative_shard_hashes)
      hashes << " " << hex << hash;
    return out << "tcs=" << hi.total_chunk_size << hashes.str();
  }
  }

  auto ECUtilL::HashInfo::generate_test_instances() -> list<HashInfo>
  {
    list<HashInfo> o;
    o.push_back(HashInfo(3));
    {
      bufferlist bl;
      bl.append_zero(20);
      map<int, bufferlist> buffers;
      buffers[0] = bl;
      buffers[1] = bl;
      buffers[2] = bl;
      o.back().append(0, buffers);
      o.back().append(20, buffers);
    }
    o.push_back(HashInfo(4));
    return o;
  }

  // 两套后端沿用同一个内部属性名。
  const string HINFO_KEY = "hinfo_key";

  // 仅完全匹配时识别为校验属性。
  bool ECUtilL::is_hinfo_key_string(const string &key)
  {
    return key == HINFO_KEY;
  }

  // 返回长期有效的属性键引用。
  const string &ECUtilL::get_hinfo_key()
  {
    return HINFO_KEY;
  }
}
