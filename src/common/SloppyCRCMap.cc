// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/SloppyCRCMap.h"
#include "common/Formatter.h"

using namespace std;
using ceph::bufferlist;

// 按写入范围更新校验表，输入链的第一个字节对应对象偏移 offset。
void SloppyCRCMap::write(uint64_t offset, uint64_t len, const bufferlist& bl,
			 std::ostream *out)
{
  // 短写可能在下一个块边界前结束，用有符号余量表示跳过首块后已经没有数据。
  int64_t left = len;
  uint64_t pos = offset;
  // 块内偏移决定首块有多少旧数据未被覆盖。
  unsigned o = offset % block_size;
  if (o) {
    // 缺少块首的原始字节，不能用这次写入的数据重建整块校验值。
    // 这里只判断起点是否对齐，即使长度为零也会删除该项。
    crc_map.erase(offset - o);
    if (out)
      *out << "write invalidate " << (offset - o) << "\n";
    // 直接移到下一块起点，即使本次写入只落在首块内。
    pos += (block_size - o);
    left -= (block_size - o);
  }
  // 每轮只取一个完全落在写入区间内的块。
  while (left >= block_size) {
    bufferlist t;
    // 把对象位置换成链内偏移，临时切片共享底层缓冲，离开本轮即释放引用。
    // 若切片越过输入链末端，异常会传给调用方，此前的表项修改仍然保留。
    t.substr_of(bl, pos - offset, block_size);
    // 各块独立从全一初值计算，读取时无需先校验前一块。
    crc_map[pos] = t.crc32c(crc_iv);
    if (out)
      *out << "write set " << pos << " " << crc_map[pos] << "\n";
    // 位置和剩余字节数同步推进，保留不足一块的余量供末尾判断。
    pos += block_size;
    left -= block_size;
  }
  // 只有正余量才触及新的尾块，整块结束时要保留相邻记录。
  if (left > 0) {
    crc_map.erase(pos);
    if (out)
      *out << "write invalidate " << pos << "\n";
  }
}

// 对读回数据中有记录的完整块逐个比对，保留原有期望值。
int SloppyCRCMap::read(uint64_t offset, uint64_t len, const bufferlist& bl,
		       std::ostream *err)
{
  int errors = 0;
  int64_t left = len;
  uint64_t pos = offset;
  unsigned o = offset % block_size;
  // 首块缺少前缀，跳过它并保持校验表不变。
  if (o) {
    pos += (block_size - o);
    left -= (block_size - o);
  }
  // 尾部不足一块就结束，避免把短读当作整块损坏。
  while (left >= block_size) {
    // FIXME: this could be more efficient if we avoid doing a find()
    // on each iteration
    // 用绝对块首查找，缺项时不插入默认值，也不从本次读回数据学习。
    std::map<uint64_t,uint32_t>::iterator p = crc_map.find(pos);
    if (p != crc_map.end()) {
      bufferlist t;
      // 只对命中的块截取相对读起点的字节范围。
      t.substr_of(bl, pos - offset, block_size);
      // 沿用写入时的初值，避免同一数据因起始状态不同而误报。
      uint32_t crc = t.crc32c(crc_iv);
      // 不匹配时按块累计，继续核对后续块。
      if (p->second != crc) {
	errors++;
	// 错误流可为空，省略偏移和期望值的输出不影响计数。
	if (err)
	  *err << "offset " << pos << " len " << block_size
	       << " has crc " << crc << " expected " << p->second << "\n";
      }
    }
    // 无论命中与否都跨过本块，下一轮仍按原读结果定位。
    pos += block_size;
    left -= block_size;
  }
  // 零也可能表示没有任何可比对的整块。
  return errors;  
}

// 丢弃截断后无法再完整读出的块记录。
void SloppyCRCMap::truncate(uint64_t offset)
{
  // 向下取整使截断点所在的残块也失效。
  offset -= offset % block_size;
  // 表中允许有空洞，从第一个不小于边界的键开始即可。
  std::map<uint64_t,uint32_t>::iterator p = crc_map.lower_bound(offset);
  // 沿删除操作返回的后继迭代，保留边界之前的完整块。
  while (p != crc_map.end())
    p = crc_map.erase(p);
}

// 用预先计算的零块校验值更新清零或打洞覆盖的范围。
void SloppyCRCMap::zero(uint64_t offset, uint64_t len)
{
  int64_t left = len;
  uint64_t pos = offset;
  unsigned o = offset % block_size;
  // 首块未清零的前缀仍未知，只能撤销旧记录。
  if (o) {
    crc_map.erase(offset - o);
    // 跳至第一个可能全零的块，短范围会使余量变为负数。
    pos += (block_size - o);
    left -= (block_size - o);
  }
  // 完整块的长度与初值相同，可共用一个结果而无需逐块分配零缓冲。
  while (left >= block_size) {
    crc_map[pos] = zero_crc;
    pos += block_size;
    left -= block_size;
  }
  // 尾块仍有未覆盖的后缀，不能套用零块校验值。
  if (left > 0)
    crc_map.erase(pos);
}

// 按源与目标的字节对应关系转移校验记录，源表按轮查询且未做快照。
void SloppyCRCMap::clone_range(uint64_t offset, uint64_t len,
			       uint64_t srcoff, const SloppyCRCMap& src,
			       std::ostream *out)
{
  int64_t left = len;
  uint64_t pos = offset;
  // 源起点独立于目标起点，后续两端必须前进相同的字节数。
  uint64_t srcpos = srcoff;
  unsigned o = offset % block_size;
  // 目标首块的前缀不在复制范围内，先删除原先的整块记录。
  if (o) {
    crc_map.erase(offset - o);
    pos += (block_size - o);
    // 按目标的对齐距离跳过源前缀，单独对齐源会改变复制关系。
    srcpos += (block_size - o);
    left -= (block_size - o);
    if (out)
      *out << "clone_range invalidate " << (offset - o) << "\n";
  }
  // 只尝试为被完整替换的目标块寻找对应记录。
  while (left >= block_size) {
    // FIXME: this could be more efficient.
    // 粒度相同时，一个源校验值才可能刚好覆盖整个目标块。
    if (block_size == src.block_size) {
      // 精确匹配源块首，若两端块内偏移不同，跨源块的区间就查不到记录。
      map<uint64_t,uint32_t>::const_iterator p = src.crc_map.find(srcpos);
      if (p != src.crc_map.end()) {
	// 源记录已经使用相同初值，可直接覆盖目标的旧值。
	crc_map[pos] = p->second;
	if (out)
	  *out << "clone_range copy " << pos << " " << p->second << "\n";
      } else {
	// 源内容未知时清除目标旧值，避免后续读拿复制前的数据作比较。
	crc_map.erase(pos);
	if (out)
	  *out << "clone_range invalidate " << pos << "\n";
      }
    } else {
      // 块长不同且此处没有源字节可重算，目标整块也只能失效。
      crc_map.erase(pos);
      if (out)
	*out << "clone_range invalidate " << pos << "\n";
    }
    // 保持源和目标的偏移差不变，继续检查下一整块。
    pos += block_size;
    srcpos += block_size;
    left -= block_size;
  }
  // 末尾若只替换了目标块的前缀，旧校验值同样失效。
  if (left > 0) {
    crc_map.erase(pos);
    if (out)
      *out << "clone_range invalidate " << pos << "\n";
  }
}

// 把可恢复校验表所需的字段追加到调用方的缓冲链。
void SloppyCRCMap::encode(bufferlist& bl) const
{
  // 结构版本和最低兼容版本均为一，先预留结构长度。
  ENCODE_START(1, 1, bl);
  // 先写每块字节数，解码端据此重算零块校验值。
  encode(block_size, bl);
  // 只写已有的偏移与校验值，不为缺失的块补零。
  encode(crc_map, bl);
  // 根据实际追加的字节数回填结构长度。
  ENCODE_FINISH(bl);
}

// 按编码顺序就地恢复成员，解码异常会向上传播，已改动的成员不会自动回滚。
void SloppyCRCMap::decode(bufferlist::const_iterator& bl)
{
  // 先检查版本兼容性和声明长度，再读取结构内字段。
  DECODE_START(1, bl);
  uint32_t bs;
  decode(bs, bl);
  // 块长决定零块内容的长度，不能沿用解码前缓存的结果。
  set_block_size(bs);
  // 从当前位置恢复稀疏映射，读回校验时仍以块首偏移查找。
  decode(crc_map, bl);
  // 检查是否越过结构末端，并跳过兼容版本中未读取的尾部字段。
  DECODE_FINISH(bl);
}

void SloppyCRCMap::dump(ceph::Formatter *f) const
{
  f->dump_unsigned("block_size", block_size);
  f->open_array_section("crc_map");
  for (map<uint64_t,uint32_t>::const_iterator p = crc_map.begin(); p != crc_map.end(); ++p) {
    f->open_object_section("crc");
    f->dump_unsigned("offset", p->first);
    f->dump_unsigned("crc", p->second);
    f->close_section();
  }
  f->close_section();
}

list<SloppyCRCMap> SloppyCRCMap::generate_test_instances()
{
  list<SloppyCRCMap> ls;
  ls.emplace_back();
  ls.push_back(SloppyCRCMap(2));
  bufferlist bl;
  bl.append("some data");
  ls.back().write(1, bl.length(), bl);
  ls.back().write(10, bl.length(), bl);
  ls.back().zero(4, 2);
  return ls;
}
