// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

#include "inode_backtrace.h"

#include "common/Formatter.h"
#include "include/container_ios.h"

/* inode_backpointer_t */

// 为祖先链中的每一跳单独编码，使读端能按该跳的长度找到下一跳。
void inode_backpointer_t::encode(ceph::buffer::list& bl) const
{
  // 第 2 版引入兼容版本和长度，要求读端至少支持第 2 版。
  ENCODE_START(2, 2, bl);
  // 父目录号和名字共同定位指向子 inode 的目录项。
  encode(dirino, bl);
  encode(dname, bl);
  // 随目录项保存子 inode 当时的版本，供同一来源的两份记录比新旧。
  encode(version, bl);
  // 回填这一跳的载荷长度。
  ENCODE_FINISH(bl);
}

// 从带版本的反向指针恢复一跳，供祖先向量逐项解码。
void inode_backpointer_t::decode(ceph::buffer::list::const_iterator& bl)
{
  // 从第 2 版起才读取兼容版本和长度，避免把旧记录的目录号当作头部。
  DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
  // 先还原父目录内的链接，再读出该链接所对应的子 inode 版本。
  decode(dirino, bl);
  decode(dname, bl);
  decode(version, bl);
  // 有长度边界时检查是否越界，并跳过兼容新版本追加的字段。
  DECODE_FINISH(bl);
}

// 第 3 版回溯中的每一跳都没有独立版本头，游标直接指向父目录号。
void inode_backpointer_t::decode_old(ceph::buffer::list::const_iterator& bl)
{
  using ceph::decode;
  // 必须恰好消费这三个字段，外层循环靠当前位置读取下一跳。
  decode(dirino, bl);
  decode(dname, bl);
  decode(version, bl);
}

void inode_backpointer_t::dump(ceph::Formatter *f) const
{
  f->dump_unsigned("dirino", dirino);
  f->dump_string("dname", dname);
  f->dump_unsigned("version", version);
}

std::list<inode_backpointer_t> inode_backpointer_t::generate_test_instances()
{
  std::list<inode_backpointer_t> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().dirino = 1;
  ls.back().dname = "foo";
  ls.back().version = 123;
  return ls;
}


/*
 * inode_backtrace_t
 */

// 组装对象的 parent 扩展属性值，实际写入和脏标记清理由 CInode 跟踪。
void inode_backtrace_t::encode(ceph::buffer::list& bl) const
{
  // 第 5 版在尾部追加池信息，第 4 版读端可按结构长度略过它。
  ENCODE_START(5, 4, bl);
  // 先给出起点，再依次写入直接父目录到更高祖先的各跳。
  encode(ino, bl);
  encode(ancestors, bl);
  // 即使属性写在旧池，首个池号仍指向当前池，后面才列出历史池。
  encode(pool, bl);
  encode(old_pools, bl);
  // 把池信息也计入整条回溯的长度。
  ENCODE_FINISH(bl);
}

// 按外层版本选择祖先记录的布局，解码异常交由读取属性的调用方处理。
void inode_backtrace_t::decode(ceph::buffer::list::const_iterator& bl)
{
  // 从第 4 版起才有兼容版本和结构长度。
  DECODE_START_LEGACY_COMPAT_LEN(5, 4, 4, bl);
  // 更早的第 1、2 版只读头就返回，既不清空已有字段也不消费剩余载荷。
  if (struct_v < 3)
    return;  // sorry, the old data was crap
  // 两种可用布局都先记录这条链所属的 inode。
  decode(ino, bl);
  // 第 4 版起向量内的每一跳都能调用自己的版本化解码器。
  if (struct_v >= 4) {
    decode(ancestors, bl);
  } else {
    // 第 3 版的计数表示反向指针条数，每条都紧接在上一条之后。
    __u32 n;
    decode(n, bl);
    // 这里向已有向量追加，复用对象时需预先清掉旧链。
    while (n--) {
      ancestors.push_back(inode_backpointer_t());
      // 直接填充刚追加的末项，保持从近到远的顺序。
      ancestors.back().decode_old(bl);
    }
  }
  // 旧版不覆盖池字段，新对象保留池号 -1，按 inode 打开时不会据此跳转。
  if (struct_v >= 5) {
    // 先恢复查找目标，再恢复迁池前用过的池号列表。
    decode(pool, bl);
    decode(old_pools, bl);
  }
  // 有长度头时将游标推进到本条回溯的末尾，越界则抛出解码异常。
  DECODE_FINISH(bl);
}

void inode_backtrace_t::dump(ceph::Formatter *f) const
{
  f->dump_unsigned("ino", ino);
  f->open_array_section("ancestors");
  for (auto p = ancestors.begin(); p != ancestors.end(); ++p) {
    f->open_object_section("backpointer");
    p->dump(f);
    f->close_section();
  }
  f->close_section();
  f->dump_int("pool", pool);
  f->open_array_section("old_pools");
  for (auto p = old_pools.begin(); p != old_pools.end(); ++p) {
    f->dump_int("old_pool", *p);
  }
  f->close_section();
}

std::list<inode_backtrace_t> inode_backtrace_t::generate_test_instances()
{
  std::list<inode_backtrace_t> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().ino = 1;
  ls.back().ancestors.push_back(inode_backpointer_t());
  ls.back().ancestors.back().dirino = 123;
  ls.back().ancestors.back().dname = "bar";
  ls.back().ancestors.back().version = 456;
  ls.back().pool = 0;
  ls.back().old_pools.push_back(10);
  ls.back().old_pools.push_back(7);
  return ls;
}

// 沿同一 inode 的两条回溯比较版本方向，并分别报告目录项是否等价、链是否分叉。
int inode_backtrace_t::compare(const inode_backtrace_t& other,
                               bool *equivalent, bool *divergent) const
{
  // 只检查双方都有的层级，较长一侧多出的祖先不参与判定。
  int min_size = std::min(ancestors.size(),other.ancestors.size());
  // 先假定等价且没有分叉，遇到反证才改写输出。
  *equivalent = true;
  *divergent = false;
  // 任一链为空就没有可比较的版本，返回零且保留初始判断。
  if (min_size == 0)
    return 0;
  // 首跳的版本来自同一个起点，正值表示本侧更新，负值表示对侧更新。
  int comparator = 0;
  if (ancestors[0].version > other.ancestors[0].version)
    comparator = 1;
  else if (ancestors[0].version < other.ancestors[0].version)
    comparator = -1;
  // 首跳换了父目录或名字就直接判分叉，即使两边版本有先后也一样。
  if (ancestors[0].dirino != other.ancestors[0].dirino ||
      ancestors[0].dname != other.ancestors[0].dname)
    *divergent = true;
  // 继续向上核对各级目录项，版本相等的层级沿用此前的方向。
  for (int i = 1; i < min_size; ++i) {
    // 分叉后停止比较，留到循环外统一撤销等价标记。
    if (*divergent) {
      /**
       * we already know the dentries and versions are
       * incompatible; no point checking farther
       */
      break;
    }
    // 高层目录项不同只判不等价，直接返回此前的方向，跳过本层版本。
    if (ancestors[i].dirino != other.ancestors[i].dirino ||
        ancestors[i].dname != other.ancestors[i].dname) {
      *equivalent = false;
      return comparator;
    } else if (ancestors[i].version > other.ancestors[i].version) {
      // 此前本侧较旧而本层较新，两个方向无法同时成立。
      if (comparator < 0)
        *divergent = true;
      // 即使发生反转，返回值也采用本层方向，调用方还需检查分叉标记。
      comparator = 1;
    } else if (ancestors[i].version < other.ancestors[i].version) {
      // 此前本侧较新而本层较旧，同样记为分叉并改用本层方向。
      if (comparator > 0)
        *divergent = true;
      comparator = -1;
    }
  }
  // 版本方向冲突时，即使目录号和名字逐层相同也不能判为等价。
  if (*divergent)
    *equivalent = false;
  return comparator;
}

std::ostream& operator<<(std::ostream& out, const inode_backpointer_t& ib) {
  return out << "<" << ib.dirino << "/" << ib.dname << " v" << ib.version << ">";
}

std::ostream& operator<<(std::ostream& out, const inode_backtrace_t& it) {
  return out << "(" << it.pool << ")" << it.ino << ":" << it.ancestors << "//" << it.old_pools;
}
