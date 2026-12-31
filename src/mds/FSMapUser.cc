#include "FSMapUser.h"
#include "common/Formatter.h"

// 按客户端订阅协议写出版本、默认编号和文件系统列表。
void FSMapUser::encode(ceph::buffer::list& bl, uint64_t features) const
{
  ENCODE_START(1, 1, bl);
  // 先写全局地图版本，使接收方可以对照订阅进度。
  encode(epoch, bl);
  // 单独保留旧客户端使用的默认文件系统编号。
  encode(legacy_client_fscid, bl);
  std::vector<fs_info_t> fs_list;
  // 按键序复制值，每个值内部已带编号。
  for (auto p = filesystems.begin(); p != filesystems.end(); ++p)
    fs_list.push_back(p->second);
  // 将对端特性向下传给列表内各项的编码器。
  encode(fs_list, bl, features);
  ENCODE_FINISH(bl);
}

// 从一份完整目录重建按编号查询的索引。
void FSMapUser::decode(ceph::buffer::list::const_iterator& p)
{
  DECODE_START(1, p);
  // 按发送顺序先恢复版本和默认选择。
  decode(epoch, p);
  decode(legacy_client_fscid, p);
  std::vector<fs_info_t> fs_list;
  // 先读完列表再清空旧索引，避免残留已移除的文件系统。
  decode(fs_list, p);
  filesystems.clear();
  // 用条目内编号重建键，重复编号由靠后的条目覆盖。
  for (auto p = fs_list.begin(); p != fs_list.end(); ++p)
    filesystems[p->cid] = *p;
  DECODE_FINISH(p);
}

// 将每个目录项单独封装，编号在前、名称在后。
void FSMapUser::fs_info_t::encode(ceph::buffer::list& bl, uint64_t features) const
{
  ENCODE_START(1, 1, bl);
  // 该编号是接收方重建映射时唯一的键来源。
  encode(cid, bl);
  encode(name, bl);
  ENCODE_FINISH(bl);
}

// 按条目自身的版本边界读取编号和名称。
void FSMapUser::fs_info_t::decode(ceph::buffer::list::const_iterator& p)
{
  DECODE_START(1, p);
  // 先恢复索引键，再读挂载时使用的名称。
  decode(cid, p);
  decode(name, p);
  DECODE_FINISH(p);
}

std::list<FSMapUser> FSMapUser::generate_test_instances()
{
  std::list<FSMapUser> ls;
  FSMapUser m;
  m.epoch = 2;
  m.legacy_client_fscid = 1;
  m.filesystems[1].cid = 1;
  m.filesystems[2].name = "cephfs2";
  m.filesystems[2].cid = 2;
  m.filesystems[1].name = "cephfs1";
  ls.push_back(std::move(m));
  return ls;
}


void FSMapUser::print(std::ostream& out) const
{
  out << "e" << epoch << std::endl;
  out << "legacy_client_fscid: " << legacy_client_fscid << std::endl;
  for (auto &p : filesystems)
    out << " id " <<  p.second.cid << " name " << p.second.name << std::endl;
}

void FSMapUser::print_summary(ceph::Formatter *f, std::ostream *out) const
{
  std::map<std::string,int> by_state;

  if (f) {
    f->dump_unsigned("epoch", get_epoch());
    for (auto &p : filesystems) {
      f->dump_unsigned("id", p.second.cid);
      f->dump_string("name", p.second.name);
    }
  } else {
    *out << "e" << get_epoch() << ":";
    for (auto &p : filesystems)
      *out << " " << p.second.name << "(" << p.second.cid << ")";
  }
}
