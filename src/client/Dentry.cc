// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/types.h"
#include "include/utime.h"

#include "Client.h"
#include "Dentry.h"
#include "Dir.h"
#include "Inode.h"

#include "common/Formatter.h"
#include "common/strescape.h"

// 验证当前线程已持有客户端锁，引用计数和淘汰状态依赖同一把锁串行修改。
void Dentry::assert_client_locked() const
{
  ceph_assert(ceph_mutex_is_locked_by_me(client->client_lock));
}

void Dentry::dump(Formatter *f) const
{
  f->dump_string("name", name);
  f->dump_stream("dir") << dir->parent_inode->ino;
  if (inode)
    f->dump_stream("ino") << inode->ino;
  f->dump_int("ref", ref);
  f->dump_int("offset", offset);
  if (lease_mds >= 0) {
    f->dump_int("lease_mds", lease_mds);
    f->dump_stream("lease_ttl") << lease_ttl;
    f->dump_unsigned("lease_gen", lease_gen);
    f->dump_unsigned("lease_seq", lease_seq);
  }
  f->dump_int("cap_shared_gen", cap_shared_gen);
}

void Dentry::print(std::ostream& os) const
{
  os << dir->parent_inode->vino();
  os << "[";
  os << "\"" << binstrprint(name) << "\"";
  if (!alternate_name.empty()) {
    os << " altn=\"" << binstrprint(alternate_name, 16) << "\"";
  }
  os << " ref=" << ref;
  if (inode) {
    os << " ino=" << inode->vino();
  } else {
    os << " ino=nil";
  }
  os << " csg=" << cap_shared_gen;
  if (is_renaming) {
    os << " is_renaming=true";
  }
  os << "]";
}

// 智能指针取得目录项时沿用缓存的引用及固定规则。
void intrusive_ptr_add_ref(Dentry* dn)
{
  // 首个额外引用会阻止 LRU 淘汰此项。
  dn->get();
}

// 智能指针放弃目录项时由目录项自身决定是否销毁。
void intrusive_ptr_release(Dentry* dn)
{
  // 最后一次释放可能删除对象，调用后不再访问它。
  dn->put();
}
