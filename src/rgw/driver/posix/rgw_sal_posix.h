// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include "rgw_sal_filter.h"
#include "rgw_sal_store.h"
#include "rgw_quota.h"
#include <cstdint>
#include <memory>
#include "common/dout.h"
#include "bucket_cache.h"
#include "posixDB.h"

class RGWLC;

namespace rgw { namespace sal {

class POSIXDriver;
class POSIXBucket;
class POSIXObject;
// 删除版本时沿用 SAL 的结果结构，向请求层带回版本号和删除标记。
using DeleteResult = rgw::sal::Object::DeleteOp::Result;
// 列表缓存通过驱动补查单项，通过桶扫描整个目录。
using BucketCache = file::listing::BucketCache<POSIXDriver, POSIXBucket>;

/* integration w/bucket listing cache */
// 扫描方逐项交出目录记录，回调的负返回值可中止遍历。
using fill_cache_cb_t = file::listing::fill_cache_cb_t;

// 同一种目录 inode 可以承载不同对象布局，扩展属性保存这层区别。
struct ObjectType {
  // 这些数值会写入磁盘，解码时按原编号选择实体。
  enum Type {
    // 尚未指定实体布局时保留零值。
    UNKNOWN = 0,
    // 普通文件直接承载正文或单个分片。
    FILE = 1,
    // 普通目录提供子项查找和遍历。
    DIRECTORY = 2,
    // 一个目录容纳同名对象的多个实例和当前版本链接。
    VERSIONED = 3,
    // 各分片文件按名称顺序组成逻辑正文。
    MULTIPART = 4,
    // 版本目录中的同名链接指向选中的实例。
    SYMLINK = 5,
  };
  // 固定用四字节保存类型码，解码时也能容纳未知编号。
  uint32_t type{UNKNOWN};

  // 允许直接用枚举值替换已有类型码。
  ObjectType &operator=(ObjectType::Type &&_t) {
    type = _t;
    return *this;
  };

  // 默认构造沿用未知类型。
  ObjectType() {}
  // 从实体报告的布局构造可序列化的属性值。
  ObjectType(Type _t) : type(_t){}

  // 比较两个已包装的类型码，无需读取文件状态。
  bool operator==(const ObjectType &t) const { return (type == t.type); }
  // 查找和列举分支可以直接与枚举常量比较。
  bool operator==(const ObjectType::Type &t) const { return (type == t); }

  // 写入对象类型扩展属性时采用第一版编码。
  void encode(bufferlist &bl) const {
    ENCODE_START(1, 1, bl);
    // 负载只包含布局编号，文件名由目录项另行提供。
    encode(type, bl);
    ENCODE_FINISH(bl);
  }

  // 按版本头读取属性，具体能否构造实体由目录查找时判断。
  void decode(bufferlist::const_iterator &bl) {
    DECODE_START(1, bl);
    // 取回原始编号，此处不检查枚举范围。
    ceph::decode(type, bl);
    DECODE_FINISH(bl);
  }
  friend inline std::ostream &operator<<(std::ostream &out,
                                         const ObjectType &t) {
    switch (t.type) {
    case UNKNOWN:
      out << "UNKNOWN";
      break;
    case FILE:
      out << "FILE";
      break;
    case DIRECTORY:
      out << "DIRECTORY";
      break;
    case VERSIONED:
      out << "VERSIONED";
      break;
    case MULTIPART:
      out << "MULTIPART";
      break;
    case SYMLINK:
      out << "SYMLINK";
      break;
    }
    return out;
  }
};
WRITE_CLASS_ENCODER(ObjectType);

class Directory;

// 用同一套接口访问桶下的文件、目录以及版本链接。
class FSEnt {
protected:
  // 相对于父目录的文件系统名称，可能已编码命名空间和版本。
  std::string fname;
  // 借用父目录来定位相对路径，根目录可没有父项。
  Directory* parent;
  // 当前实体持有打开的描述符，负值表示尚未打开或已经关闭。
  int fd{-1};
  // 记录上次探测的存在状态，创建文件本身未必刷新此值。
  bool exist{false};
  // 保存文件系统快照，分片和版本目录可用逻辑正文长度覆盖大小。
  struct statx stx;
  // 命中快照时基类跳过系统调用，强制查询会先清除此位。
  bool stat_done{false};
  // 借用驱动上下文供创建子实体时传递。
  CephContext* ctx;

public:
  // 普通扫描没有额外的版本标志。
  static constexpr uint32_t FLAG_NONE =      0x0;
  // 扫描版本目录时标出与选中实例同名的条目。
  static constexpr uint32_t FLAG_CURRENT =   0x2;
  // 标记代表删除操作的版本，供列表区分空正文。
  static constexpr uint32_t FLAG_DELETE_MARKER =   0x4;

  // 仅知道路径时推迟存在性检查。
  FSEnt(std::string _name, Directory* _parent, CephContext* _ctx) : fname(_name), parent(_parent), ctx(_ctx) {}
  // 目录查找已取得状态时直接复用快照。
  FSEnt(std::string _name, Directory* _parent, struct statx& _stx, CephContext* _ctx) : fname(_name), parent(_parent), exist(true), stx(_stx), stat_done(true), ctx(_ctx) {}
  // 复制路径和状态但让描述符保持初值，副本需自行打开。
  FSEnt(const FSEnt& _e) :
    fname(_e.fname),
    parent(_e.parent),
    exist(_e.exist),
    stx(_e.stx),
    stat_done(_e.stat_done),
    ctx(_e.ctx)
  { }

  // 支持通过基类指针销毁，具体实体负责关闭描述符。
  virtual ~FSEnt() { }

  // 借出当前描述符，调用前需确认打开成功。
  int get_fd() { return fd; };
  // 返回实体所用的路径分量，修改引用不会在磁盘上改名。
  std::string& get_name() { return fname; }
  // 子项通过父目录取得相对路径操作的起点。
  Directory* get_parent() { return parent; }
  // 只返回缓存的存在位，不发起新查询。
  bool exists() { return exist; }
  // 读取大小和时间前需先取得有效快照。
  struct statx& get_stx() { return stx; }
  // 具体布局由派生类报告，基类没有可用的布局信息。
  virtual ObjectType get_type() { return ObjectType::UNKNOWN; };

  // 创建时可请求临时实体，已有项的反馈规则由具体布局决定。
  virtual int create(const DoutPrefixProvider *dpp, bool* existed = nullptr, bool temp_file = false) = 0;
  // 打开后才能通过描述符访问正文或扩展属性。
  virtual int open(const DoutPrefixProvider *dpp) = 0;
  // 显式关闭让调用方有机会检查同步或关闭错误。
  virtual int close() = 0;
  // 默认复用快照，强制刷新时按名称查询且不跟随末级链接。
  virtual int stat(const DoutPrefixProvider *dpp, bool force = false);
  // 目录按删除策略处理子项，版本删除还可能填写操作结果。
  virtual int remove(const DoutPrefixProvider* dpp, optional_yield y, bool delete_children, DeleteResult* result) = 0;
  // 把缓冲区内容写到实体的指定字节偏移，名字发布另有入口。
  virtual int write(int64_t ofs, bufferlist& bl, const DoutPrefixProvider* dpp, optional_yield y) = 0;
  // 实现把第二个参数当剩余字节数，返回本次实际读取量。
  virtual int read(int64_t ofs, int64_t end, bufferlist& bl, const DoutPrefixProvider* dpp, optional_yield y) = 0;
  // 先写可选附加属性，再写含布局码的属性集，出错时已写部分仍在。
  virtual int write_attrs(const DoutPrefixProvider* dpp, optional_yield y, Attrs& attrs, Attrs* extra_attrs);
  // 打开实体后从描述符取得扩展属性。
  virtual int read_attrs(const DoutPrefixProvider* dpp, optional_yield y, Attrs& attrs);
  // 向指定目录复制实体，目标名由调用方提供。
  virtual int copy(const DoutPrefixProvider *dpp, optional_yield y, Directory* dst_dir, const std::string& name) = 0;
  // 调用方提供中间名，最终名称由实体自身保存。
  virtual int link_temp_file(const DoutPrefixProvider* dpp, optional_yield y, std::string target_fname) = 0;
  // 复制实体包装并保留动态类型，不复制磁盘数据。
  virtual std::unique_ptr<FSEnt> clone_base() = 0;
  // 从键、状态和属性组装列表项，交由调用方决定如何入缓存。
  virtual int fill_cache(const DoutPrefixProvider* dpp, optional_yield y, fill_cache_cb_t& cb, uint32_t flags);
  // 不承载版本的实体没有当前实例号。
  virtual std::string get_cur_version() { return ""; };
};

// 普通 PUT 用同一个描述符写正文和属性，之后才把文件挂到对象名下。
class File : public FSEnt {
protected:

public:
  // 新写入只需先记录预定名称和所属目录。
  File(std::string _name, Directory* _parent, CephContext* _ctx) : FSEnt(_name, _parent, _ctx)
    {}
  // 查到普通文件后沿用目录查询得到的大小和时间。
  File(std::string _name, Directory* _parent, struct statx& _stx, CephContext* _ctx) : FSEnt(_name, _parent, _stx, _ctx)
    {}
  // 文件副本保留路径，独立管理打开状态。
  File(const File& _f) : FSEnt(_f) {}
  // 析构时尝试同步并关闭，无法向调用方报告错误。
  virtual ~File() { close(); }

  // 返回快照中的字节数，写入后不会自动递增。
  virtual uint64_t get_size() { return stx.stx_size; }
  // 写扩展属性时把布局记为普通文件。
  virtual ObjectType get_type() override { return ObjectType::FILE; };


  // 临时模式在父目录用 O_TMPFILE 创建匿名文件，普通模式按名打开或创建。
  virtual int create(const DoutPrefixProvider *dpp, bool* existed = nullptr, bool temp_file = false) override;
  // 已有描述符时直接复用，避免按最终名字误开旧对象。
  virtual int open(const DoutPrefixProvider *dpp) override;
  // 先同步再关闭，同步失败会提前返回并保留描述符。
  virtual int close() override;
  // 基类查询成功后还要确认模式为普通文件。
  virtual int stat(const DoutPrefixProvider *dpp, bool force = false) override;
  // 缓存显示不存在或解除链接时名字已消失都按成功处理。
  virtual int remove(const DoutPrefixProvider* dpp, optional_yield y, bool delete_children, DeleteResult* result) override;
  // 按字节定位并循环补写短写，后续失败不会撤销先前写入。
  virtual int write(int64_t ofs, bufferlist& bl, const DoutPrefixProvider* dpp, optional_yield y) override;
  // 单次最多读取 READ_SIZE 字节，将实读内容追加到输出缓冲区。
  virtual int read(int64_t ofs, int64_t end, bufferlist& bl, const DoutPrefixProvider* dpp, optional_yield y) override;
  // 先移除已有目标再调用一次范围复制，失败时不会恢复旧目标。
  virtual int copy(const DoutPrefixProvider *dpp, optional_yield y, Directory* dst_dir, const std::string& name) override;
  // 描述符有效时先用 linkat 挂中间名，再用 renameat 替换最终名，改名失败可能留下中间名。
  virtual int link_temp_file(const DoutPrefixProvider* dpp, optional_yield y, std::string target_fname) override;
  // 供持有基类指针的调用方复制文件包装。
  virtual std::unique_ptr<FSEnt> clone_base() override {
    return std::make_unique<File>(*this);
  }
  // 复制到另一目录时可直接在文件副本上改写目标路径。
  std::unique_ptr<File> clone() {
    return std::make_unique<File>(*this);
  }
};

// 桶和各类对象目录共用相对路径操作，普通目录本身不提供正文。
class Directory : public FSEnt {
protected:

public:
  // 记录待创建目录的位置，根目录打开时允许父项为空。
  Directory(std::string _name, Directory* _parent, CephContext* _ctx) : FSEnt(_name, _parent, _ctx)
    {}
  // 用已查明的目录状态初始化包装。
  Directory(std::string _name, Directory* _parent, struct statx& _stx, CephContext* _ctx) : FSEnt(_name, _parent, _stx, _ctx)
    {}
  // 复制目录时不共享遍历所用的描述符。
  Directory(const Directory& _d) : FSEnt(_d) {}
  // 销毁目录包装时释放已打开的目录句柄。
  virtual ~Directory() { close(); }

  // 普通目录按子项遍历，无需解释版本或分片。
  virtual ObjectType get_type() override { return ObjectType::DIRECTORY; };

  // 不跟随末级链接探测目标，查询失败也返回假。
  virtual bool file_exists(std::string& name);

  // 普通目录拒绝临时模式，已有同名项时允许继续。
  virtual int create(const DoutPrefixProvider *dpp, bool* existed = nullptr, bool temp_file = false) override;
  // 只打开目录且不跟随末级链接，根路径以当前工作目录为基准。
  virtual int open(const DoutPrefixProvider *dpp) override;
  // 关闭后重置描述符，重复关闭直接成功。
  virtual int close() override;
  // 核对模式，防止把普通文件当作子目录使用。
  virtual int stat(const DoutPrefixProvider *dpp, bool force = false) override;
  // 将是否递归清理子项的选择交给目录删除逻辑。
  virtual int remove(const DoutPrefixProvider* dpp, optional_yield y, bool delete_children, DeleteResult* result) override;
  // 跳过自身和上级目录，回调返回负值中止，只有 -EAGAIN 转为正常结束。
  template <typename F>
    int for_each(const DoutPrefixProvider* dpp, const F& func);
  // 目标存在时交换两项再清理旧内容，清理失败时目标可能已经换新。
  virtual int rename(const DoutPrefixProvider* dpp, optional_yield y, Directory* dst_dir, std::string dst_name);
  // 普通目录拒绝直接写入正文，返回 -EINVAL。
  virtual int write(int64_t ofs, bufferlist& bl, const DoutPrefixProvider* dpp, optional_yield y) override;
  // 普通目录没有可按偏移读取的字节流。
  virtual int read(int64_t ofs, int64_t end, bufferlist& bl, const DoutPrefixProvider* dpp, optional_yield y) override;
  // 通过实体接口保留普通目录的遍历能力。
  virtual std::unique_ptr<FSEnt> clone_base() override {
    return std::make_unique<Directory>(*this);
  }
  // 递归复制时派生类可保留自己的目录布局。
  virtual std::unique_ptr<Directory> clone_dir() {
    return std::make_unique<Directory>(*this);
  }
  // 明确需要普通目录副本时沿用基类状态。
  std::unique_ptr<Directory> clone() {
    return std::make_unique<Directory>(*this);
  }
  // 复制目录属性后逐个复制非隐藏子项。
  virtual int copy(const DoutPrefixProvider *dpp, optional_yield y, Directory* dst_dir, const std::string& name) override;
  // 普通目录不支持匿名文件的挂名流程。
  virtual int link_temp_file(const DoutPrefixProvider* dpp, optional_yield y, std::string target_fname) override;
  // 跳过点开头的名字，再按各子项的实际布局生成列表记录。
  virtual int fill_cache(const DoutPrefixProvider* dpp, optional_yield y, fill_cache_cb_t& cb, uint32_t flags) override;

  // 先查文件模式，目录再按类型属性分派，未读到类型时默认按分片目录处理。
  int get_ent(const DoutPrefixProvider *dpp, optional_yield y, const std::string& name, const std::string& version, std::unique_ptr<FSEnt>& ent);
};

// 当前版本链接把无实例号的名称指向实际正文所在的实体。
class Symlink: public File {
  // 独占解析出的目标包装，尚未解析时为空。
  std::unique_ptr<FSEnt> target;
public:
  // 已给目标名时在同一父目录内解析，构造过程不传出错误码。
  Symlink(std::string _name, Directory* _parent, std::string _tgt, CephContext* _ctx) :
    File(_name, _parent, _ctx)
    { fill_target(nullptr, parent, fname,_tgt, target, _ctx); }
  // 仅保存链接名，留待查询状态时读取指向。
  Symlink(std::string _name, Directory* _parent, CephContext* _ctx) :
    File(_name, _parent, _ctx)
    {}
  // 复用链接快照并按给定名字建立目标包装。
  Symlink(std::string _name, Directory* _parent, struct statx& _stx, std::string _tgt, CephContext* _ctx) :
    File(_name, _parent, _stx, _ctx)
    { fill_target(nullptr, parent, fname,_tgt, target, _ctx); }
  // 从目录扫描得到的快照只描述链接自身。
  Symlink(std::string _name, Directory* _parent, struct statx& _stx, CephContext* _ctx) :
    File(_name, _parent, _stx, _ctx)
    {}
  // 复制链接时不复制已解析的目标。
  Symlink(const Symlink& _s) : File(_s) {}
  // 释放链接包装打开的描述符，目标由成员独立管理。
  virtual ~Symlink() { close(); }

  // 目标名为空时读取链接内容，找不到目标实体时仍用文件包装保留名字。
  static int fill_target(const DoutPrefixProvider *dpp, Directory* parent, std::string sname, std::string tname, std::unique_ptr<FSEnt>& ent, CephContext* _ctx);

  // 列举版本时据此跳过链接以免重复计入实例。
  virtual ObjectType get_type() override { return ObjectType::SYMLINK; };
  // 用目标实体的名称创建链接，临时模式返回 -EINVAL。
  virtual int create(const DoutPrefixProvider *dpp, bool* existed = nullptr, bool temp_file = false) override;
  // 先确认自身是链接，再尝试取得目标大小并解析目标。
  virtual int stat(const DoutPrefixProvider *dpp, bool force = false) override;
  // 已解析时读取目标属性，否则沿用基类打开路径。
  virtual int read_attrs(const DoutPrefixProvider* dpp, optional_yield y, Attrs& attrs) override;
  // 借出解析结果，调用方不能接管目标所有权。
  FSEnt* get_target() { return target.get(); }
  // 通过实体接口复制时保留链接类型。
  virtual std::unique_ptr<FSEnt> clone_base() override {
    return std::make_unique<Symlink>(*this);
  }
  // 返回需要重新解析目标的链接副本。
  std::unique_ptr<Symlink> clone() {
    return std::make_unique<Symlink>(*this);
  }
  // 沿用源实例号重建目标链接，当前实现未传出 symlinkat 的错误。
  virtual int copy(const DoutPrefixProvider *dpp, optional_yield y, Directory* dst_dir, const std::string& name) override;
};

// 分片对象用目录保存各段，读取时把逻辑偏移换算到单个文件。
class MPDirectory : public Directory {
  // 临时创建时保存随机隐藏目录名，发布前取出并清空。
  std::string tmpname;
protected:
  // 按分片文件名排序并保存各片字节数，用于逐片扣减偏移。
  std::map<std::string, int64_t> parts;
  // 连续读取同一片时复用打开的实体，跨片后替换。
  std::unique_ptr<FSEnt> cur_read_part;

public:
  // 为上传准备目录路径，此时尚未扫描分片。
  MPDirectory(std::string _name, Directory* _parent, CephContext* _ctx) : Directory(_name, _parent, _ctx)
    {}
  // 接收目录自身的快照，逻辑大小仍需汇总。
  MPDirectory(std::string _name, Directory* _parent, struct statx& _stx, CephContext* _ctx) : Directory(_name, _parent, _stx, _ctx)
    {}
  // 副本继承分片长度表，不接管临时目录名。
  MPDirectory(const MPDirectory& _d) :
    Directory(_d),
    parts(_d.parts)
    // 只有已经选中过分片才复制其包装，副本没有原描述符。
    { if (_d.cur_read_part) cur_read_part = _d.cur_read_part->clone_base(); }
  // 关闭目录，当前分片随成员销毁。
  virtual ~MPDirectory() { close(); }

  // 目录类型属性用于在后续查找时恢复分片读取逻辑。
  virtual ObjectType get_type() override { return ObjectType::MULTIPART; };
  // 临时模式先创建带随机后缀的隐藏目录。
  virtual int create(const DoutPrefixProvider *dpp, bool* existed = nullptr, bool temp_file = false) override;
  // 扣除前面各片长度后只读命中的一片，超出全部分片时返回零。
  virtual int read(int64_t ofs, int64_t end, bufferlist& bl, const DoutPrefixProvider* dpp, optional_yield y) override;
  // 没有临时名时直接成功，否则将隐藏目录改为预定名称。
  virtual int link_temp_file(const DoutPrefixProvider* dpp, optional_yield y, std::string target_fname) override;
  // 删除整个分片对象时强制连同分片一起清理。
  virtual int remove(const DoutPrefixProvider* dpp, optional_yield y, bool delete_children, DeleteResult* result) override;
  // 仅汇总带分片前缀的普通文件，遍历错误未从此接口返回。
  virtual int stat(const DoutPrefixProvider *dpp, bool force = false) override;
  // 将片号补齐至至少五位，使常用片号的字典序与数值序一致。
  std::unique_ptr<File> get_part_file(int partnum);
  // 通过实体接口复制后仍可按逻辑偏移读分片。
  virtual std::unique_ptr<FSEnt> clone_base() override {
    return std::make_unique<MPDirectory>(*this);
  }
  // 目录复制路径保留分片布局和长度表。
  virtual std::unique_ptr<Directory> clone_dir() override {
    return std::make_unique<MPDirectory>(*this);
  }
  // 直接取得分片目录副本以访问片文件接口。
  std::unique_ptr<MPDirectory> clone() {
    return std::make_unique<MPDirectory>(*this);
  }
  // 先回填对象自身，成功后再扫描目录下的分片。
  virtual int fill_cache(const DoutPrefixProvider* dpp, optional_yield y, fill_cache_cb_t& cb, uint32_t flags) override;
};

// 每个对象名对应一个版本目录，实例文件和当前版本链接分开维护。
class VersionedDirectory : public Directory {
protected:
  // 显式实例号用于按版本定位，空值允许通过同名链接选择。
  std::string instance_id;
  // 持有本次选中的实体，写入阶段也可指向尚未发布的新实例。
  std::unique_ptr<FSEnt> cur_version;

public:
  // 仅按对象名访问时推迟解析当前实例。
  VersionedDirectory(std::string _name, Directory* _parent, CephContext* _ctx) : Directory(_name, _parent, _ctx)
    {}
  // 按指定实例访问时保留版本号供打开目录后查找。
  VersionedDirectory(std::string _name, Directory* _parent, std::string _instance_id, CephContext* _ctx) :
    Directory(_name, _parent, _ctx),
    instance_id(_instance_id)
    {}
  // 接管已有实体，后续正文操作可直接转交它。
  VersionedDirectory(std::string _name, Directory* _parent, std::unique_ptr<FSEnt>&& _cur, CephContext* _ctx) :
    Directory(_name, _parent, _ctx),
    cur_version(std::move(_cur))
    {}
  // 从目录快照恢复时尚未选择正文。
  VersionedDirectory(std::string _name, Directory* _parent, struct statx& _stx, CephContext* _ctx) : Directory(_name, _parent, _stx, _ctx)
    {}
  // 复用目录状态，同时保留请求指定的实例号。
  VersionedDirectory(std::string _name, Directory* _parent, std::string _instance_id, struct statx& _stx, CephContext* _ctx) :
    Directory(_name, _parent, _stx, _ctx),
    instance_id(_instance_id)
    {}
  // 复制版本选择状态，避免两个包装共同拥有实例。
  VersionedDirectory(const VersionedDirectory& _d) :
    Directory(_d),
    instance_id(_d.instance_id),
    // 尚未解析版本时副本也保持空指针。
    cur_version(_d.cur_version ? _d.cur_version->clone_base() : nullptr)
    { }
  // 从普通目录转入版本视图时只继承目录信息。
  VersionedDirectory(const Directory& _d) :
    Directory(_d)
    { }
  // 关闭版本目录，实例由其自身的析构路径收尾。
  virtual ~VersionedDirectory() { close(); }

  // 目录属性标明此处需要解释实例名和链接。
  virtual ObjectType get_type() override { return ObjectType::VERSIONED; };
  // 建立目录并写入类型，临时写入还要在目录里创建实例文件。
  virtual int create(const DoutPrefixProvider *dpp, bool* existed = nullptr, bool temp_file = false) override;
  // 打开目录后按显式实例号查找，未选中实体也可返回成功。
  virtual int open(const DoutPrefixProvider *dpp) override;
  // 经链接找到零字节实例时还要检查删除标志，命中则返回 -ENOENT。
  virtual int stat(const DoutPrefixProvider *dpp, bool force = false) override;
  // 优先读取实例属性并恢复版本目录类型，未选中时读取目录。
  virtual int read_attrs(const DoutPrefixProvider* dpp, optional_yield y, Attrs& attrs) override;
  // 先写选中实例再写目录，后一步失败不会撤销实例属性。
  virtual int write_attrs(const DoutPrefixProvider* dpp, optional_yield y, Attrs& attrs, Attrs* extra_attrs) override;
  // 有实例才转交正文，空指针路径直接返回零。
  virtual int write(int64_t ofs, bufferlist& bl, const DoutPrefixProvider* dpp, optional_yield y) override;
  // 未选中版本时返回零字节，已选中时由实例处理偏移。
  virtual int read(int64_t ofs, int64_t end, bufferlist& bl, const DoutPrefixProvider* dpp, optional_yield y) override;
  // 先发布实例名再切换当前链接，第二步失败时实例可能已存在。
  virtual int link_temp_file(const DoutPrefixProvider* dpp, optional_yield y, std::string target_fname) override;
  // 未指定版本且目录非空时增加删除标记，指定版本时移除对应实例。
  virtual int remove(const DoutPrefixProvider* dpp, optional_yield y, bool delete_children, DeleteResult* result) override;
  // 从选中实体的文件名解出实例号，未选中时返回空串。
  virtual std::string get_cur_version() override;
  // 当前生成器将进程内递减的计数值转成十六进制实例名。
  std::string get_new_instance();
  // 提供匹配名时只移除指向该目标的链接，不匹配返回 -ENOKEY。
  int remove_symlink(const DoutPrefixProvider *dpp, optional_yield y, std::string match = "");
  // 临时文件留给后续写入，非临时文件创建后立即切换链接。
  int add_file(const DoutPrefixProvider *dpp, std::unique_ptr<FSEnt>&& file, bool* existed = nullptr, bool temp_file = false);
  // 给空文件写入删除标志后挂名，出错时尝试清理标记。
  int add_delete_marker(const DoutPrefixProvider* dpp, optional_yield y, std::unique_ptr<File>& marker, const std::string &name);
  // 借用当前选择的实体，切换版本后需重新取得。
  FSEnt* get_cur_version_ent() { return cur_version.get(); };
  // 移除旧的同名项后再创建符号链接，两步之间可能没有当前链接。
  int set_cur_version_ent(const DoutPrefixProvider *dpp, FSEnt* file);
  // 从实体接口复制时保留版本选择。
  virtual std::unique_ptr<FSEnt> clone_base() override {
    return std::make_unique<VersionedDirectory>(*this);
  }
  // 用目录接口复制时仍按版本布局分派。
  virtual std::unique_ptr<Directory> clone_dir() override {
    return std::make_unique<VersionedDirectory>(*this);
  }
  // 返回能继续操作实例链接的版本目录副本。
  std::unique_ptr<VersionedDirectory> clone() {
    return std::make_unique<VersionedDirectory>(*this);
  }
  // 目标指定实例时只复制匹配项，再为目标建立当前链接。
  virtual int copy(const DoutPrefixProvider *dpp, optional_yield y, Directory* dst_dir, const std::string& name) override;
  // 排除链接本身，按选中名称和零字节项的版本属性设置列表标志。
  virtual int fill_cache(const DoutPrefixProvider* dpp, optional_yield y, fill_cache_cb_t& cb, uint32_t flags) override;
};

// 目录名可省略版本号，定位具体实例时再把版本编码进文件名。
std::string get_key_fname(rgw_obj_key& key, bool use_version);

// 将本地默认区域组配置提供给 SAL 的放置和路由查询。
class POSIXZoneGroup : public StoreZoneGroup {
  // 借用驱动供克隆出的区域组继续使用。
  POSIXDriver* store;
  // 独占区域组配置，返回的名称引用依赖它的生命周期。
  std::unique_ptr<RGWZoneGroup> group;
  // 预留的空字符串，当前访问器直接引用配置字段。
  std::string empty;

public:
  // 接管传入的配置，驱动仍由外部持有。
  POSIXZoneGroup(POSIXDriver* _store, std::unique_ptr<RGWZoneGroup> _group) : store(_store), group(std::move(_group)) {}
  virtual ~POSIXZoneGroup() = default;

  // 读取配置中的区域组标识供桶关联。
  virtual const std::string& get_id() const override { return group->get_id(); };
  // 返回区域组名称，供按名称识别区域组。
  virtual const std::string& get_name() const override { return group->get_name(); };
  // 沿用底层配置对区域组标识的匹配规则。
  virtual int equals(const std::string& other_zonegroup) const override {
    return group->equals(other_zonegroup);
  };
  // 只检查区域组的放置目标表是否包含该键。
  virtual bool placement_target_exists(std::string& target) const override;
  // 主区域组身份来自配置中的主标记。
  virtual bool is_master_zonegroup() const override {
    return group->is_master_zonegroup();
  };
  // 对外接口使用单独设置的 API 名称。
  virtual const std::string& get_api_name() const override { return group->api_name; };
  // 把各放置目标的名称追加到调用方集合并去重。
  virtual void get_placement_target_names(std::set<std::string>& names) const override;
  // 从默认放置规则中取出目标名。
  virtual const std::string& get_default_placement_name() const override {
    return group->default_placement.name; };
  // 用常规请求的主机名列表覆盖输出。
  virtual int get_hostnames(std::list<std::string>& names) const override {
    names = group->hostnames;
    return 0;
  };
  // 网站请求使用独立的主机名列表。
  virtual int get_s3website_hostnames(std::list<std::string>& names) const override {
    names = group->hostnames_s3website;
    return 0;
  };
  // 单区域实现固定报告一个区域。
  virtual int get_zone_count() const override {
    /* currently only 1 zone supported */
    return 1;
  }
  // 不解析分层放置规则，失败时不填充输出指针。
  virtual int get_placement_tier(const rgw_placement_rule& rule,
				 std::unique_ptr<PlacementTier>* tier) {
    return -1;
  }
  // 未提供按标识查找区域的能力。
  virtual int get_zone_by_id(const std::string& id, std::unique_ptr<Zone>* zone) override {
    return -1;
  }
  // 按名称查找同样返回失败，不能解引用输出。
  virtual int get_zone_by_name(const std::string& name, std::unique_ptr<Zone>* zone) override {
    return -1;
  }
  // 清空结果后返回成功，区域计数不能用作此列表的长度。
  virtual int list_zones(std::list<std::string>& zone_ids) override {
    zone_ids.clear();
    return 0;
  }
  // 克隆时复制配置内容，两个包装独立持有各自配置。
  virtual std::unique_ptr<ZoneGroup> clone() override {
    std::unique_ptr<RGWZoneGroup>zg = std::make_unique<RGWZoneGroup>(*group.get());
    // 新包装仍借用原驱动。
    return std::make_unique<POSIXZoneGroup>(store, std::move(zg));
  }
};

// 为本地文件系统构造单区域视图，供通用请求层查询。
class POSIXZone : public StoreZone {
protected:
  // 借用所属驱动以构造区域组和新的区域视图。
  POSIXDriver* store;
  // 保存请求层可查询的域名称和标识。
  std::unique_ptr<RGWRealm> realm;
  // 持有本区域对应的默认主区域组。
  std::unique_ptr<POSIXZoneGroup> zonegroup;
  // 保存区域对外配置，与内部放置参数分开。
  std::unique_ptr<RGWZone> zone_public_config; /* external zone params, e.g., entrypoints, log flags, etc. */
  // 放置规则的存储类别和压缩配置从这里读取。
  std::unique_ptr<RGWZoneParams> zone_params; /* internal zone params, e.g., rados pools */
  // 为当前周期标识提供稳定的引用来源。
  std::unique_ptr<RGWPeriod> current_period;

public:
  // 驱动构造时在内存中建立默认区域配置。
  POSIXZone(POSIXDriver* _store) : store(_store) {
    // 先创建供域查询使用的配置对象。
    realm = std::make_unique<RGWRealm>();
    // 区域组名称和标识都采用默认值。
    std::unique_ptr<RGWZoneGroup> rzg = std::make_unique<RGWZoneGroup>("default", "default");
    // 使请求层可用默认 API 名称识别该组。
    rzg->api_name = "default";
    // 单区域组直接承担主区域组职责。
    rzg->is_master = true;
    // 把配置所有权交给 SAL 区域组包装。
    zonegroup = std::make_unique<POSIXZoneGroup>(store, std::move(rzg));
    // 分别建立外部配置、内部参数和当前周期。
    zone_public_config = std::make_unique<RGWZone>();
    zone_params = std::make_unique<RGWZoneParams>();
    current_period = std::make_unique<RGWPeriod>();

    // XXX: only default and STANDARD supported for now
    // 为默认放置目标组装存储类别表。
    RGWZonePlacementInfo info;
    RGWZoneStorageClasses sc;
    // 注册标准存储类别，不额外传入池和压缩参数。
    sc.set_storage_class("STANDARD", nullptr, nullptr);
    // 将类别表放入该目标的放置信息。
    info.storage_classes = sc;
    // 后续按默认目标名查找这份配置。
    zone_params->placement_pools["default"] = info;
  }
  ~POSIXZone() = default;

  // 克隆会重新构造默认配置，不复制运行期改动。
  virtual std::unique_ptr<Zone> clone() override {
    return std::make_unique<POSIXZone>(store);
  }
  // 借出当前区域持有的区域组。
  virtual ZoneGroup& get_zonegroup() override;
  // 压缩类型查询使用这里的内部参数。
  const RGWZoneParams& get_rgw_params();
  // 区域标识取自内部配置。
  virtual const std::string& get_id() override;
  // 区域名称沿用参数对象中的名字。
  virtual const std::string& get_name() const override;
  // 始终允许本区域接收写请求。
  virtual bool is_writeable() override;
  // 没有重定向端点，返回假且不填充地址。
  virtual bool get_redirect_endpoint(std::string* endpoint) override;
  // 从本地周期对象取得标识。
  virtual const std::string& get_current_period_id() override;
  // 借出内部配置中的系统访问凭据。
  virtual const RGWAccessKey& get_system_key() override;
  // 返回本地域配置保存的名称。
  virtual const std::string& get_realm_name() override;
  // 读取域标识时无需访问桶目录。
  virtual const std::string& get_realm_id() override;
  // 向上层报告常规 RGW 层类型。
  virtual const std::string_view get_tier_type() override { return "rgw"; }
  // 本区域不提供桶同步策略处理器。
  virtual RGWBucketSyncPolicyHandlerRef get_sync_policy_handler() override;
};

// 保留脚本管理接口，当前实现统一返回 -ENOENT。
class POSIXLuaManager : public StoreLuaManager {
  // 记录所属驱动，当前脚本操作未访问其数据库。
  POSIXDriver* store;

public:
  // 只绑定驱动，不加载脚本或软件包。
  POSIXLuaManager(POSIXDriver* _s) : store(_s)
  { }
  virtual ~POSIXLuaManager() = default;

  // 找不到脚本时不填充脚本正文。
  virtual int get_script(const DoutPrefixProvider* dpp, optional_yield y, const std::string& key, std::string& script) override;
  // 代码查询返回空内容和缺失错误。
  virtual std::tuple<rgw::lua::LuaCodeType, int> get_script_or_bytecode(const DoutPrefixProvider* dpp, optional_yield y,
                                                                        const std::string& key) override;
  // 写脚本的请求不会持久化内容。
  virtual int put_script(const DoutPrefixProvider* dpp, optional_yield y, const std::string& key, const std::string& script) override;
  // 删除请求没有对应的脚本存储可操作。
  virtual int del_script(const DoutPrefixProvider* dpp, optional_yield y, const std::string& key) override;
  // 添加包名不会修改本地包集合。
  virtual int add_package(const DoutPrefixProvider* dpp, optional_yield y, const std::string& package_name) override;
  // 移除包名也返回缺失错误。
  virtual int remove_package(const DoutPrefixProvider* dpp, optional_yield y, const std::string& package_name) override;
  // 列包失败时保留调用方原有集合。
  virtual int list_packages(const DoutPrefixProvider* dpp, optional_yield y, rgw::lua::packages_t& packages) override;
  // 当前没有可重新载入的包配置。
  virtual int reload_packages(const DoutPrefixProvider* dpp, optional_yield y) override;
};

// POSIX 驱动把正文放在文件系统，将用户和生命周期记录交给数据库，另用缓存支持桶列表。
class POSIXDriver : public StoreDriver {
protected:	
  // 借用初始化上下文，数据库构造时也接收该指针。
  CephContext *cct;
  // 驱动独占元数据数据库，用户查询和生命周期操作共用它。
  std::unique_ptr<rgw::store::POSIXDB> db;
  // 内嵌单区域配置，随驱动构造。
  POSIXZone zone;
  // 桶列表从这里读条目，写入发布后也通过它补入新项。
  std::unique_ptr<BucketCache> bucket_cache;
  // 配置指定的桶根路径，同时交给列表缓存。
  std::string base_path;
  // 持有根目录，所有普通桶相对它定位。
  std::unique_ptr<Directory> root_dir;
  // 根描述符访问器实际读取目录对象，此成员未参与该路径。
  int root_fd;
  // 向上层借出同步模块引用，初始化路径未设置具体模块。
  RGWSyncModuleInstanceRef sync_module;
  // 初始化后供桶检查配额、写入完成后更新统计，由 finalize 释放。
  RGWQuotaHandler* quota_handler{nullptr};
  // 初始化阶段创建生命周期处理器，是否启动后台处理另行决定。
  RGWLC* lc{nullptr};
  // 初始化前由调用方指定是否建表并启动生命周期线程。
  bool use_lc_thread;

public:
  // 构造阶段确定数据库位置，根目录和缓存留待初始化。
  POSIXDriver(CephContext *_cct) : StoreDriver(), cct(_cct), zone(this)
  {
    // 数据库名采用固定租户后缀。
    const static std::string tenant = "default_ns";
    // 用户数据库目录与对象根目录分别配置。
    const auto& db_path = g_conf().get_val<std::string>("rgw_posix_userdb_dir");
    // 将配置的名称前缀与租户拼成数据库名。
    const auto& db_name = g_conf().get_val<std::string>("dbstore_db_name_prefix") + "-" + tenant;
    // 通过文件系统路径拼接目录和库名。
    auto db_full_path = std::filesystem::path(db_path) / db_name;
    
    // 创建数据库包装，实际初始化由驱动工厂调用。
    db = std::make_unique<rgw::store::POSIXDB>(db_full_path.string(), cct);
  }
  // 智能指针成员随驱动释放，配额处理器另有显式收尾。
  virtual ~POSIXDriver() { }

  // 替换驱动保存的上下文，不会重新构造数据库。
  void set_context(CephContext *_cct) {
    cct = _cct;
  }

  // 在初始化读取开关前设定是否运行生命周期处理器。
  POSIXDriver& set_run_lc_thread(bool _use_lc_thread) {
    use_lc_thread = _use_lc_thread;
    return *this;
  }

  // 配置列表缓存和根目录，按开关启动生命周期处理，再创建配额处理器。
  virtual int initialize(CephContext *cct, const DoutPrefixProvider *dpp);
  // 用固定名称标识文件系统后端。
  virtual const std::string get_name() const override { return "posix"; }
  // 返回固定占位串，不能据此区分集群。
  virtual std::string get_cluster_id(const DoutPrefixProvider* dpp,  optional_yield y) override { return "PLACEHOLDER"; };
  // 只按用户标识创建包装，需要资料时再加载。
  virtual std::unique_ptr<User> get_user(const rgw_user& u) override;
  // 按访问密钥查库，成功后连同属性和版本跟踪器交出用户。
  virtual int get_user_by_access_key(const DoutPrefixProvider* dpp, const
				     std::string& key, optional_yield y,
				     std::unique_ptr<User>* user) override;
  // 邮箱命中后构造带数据库版本的用户对象。
  virtual int get_user_by_email(const DoutPrefixProvider* dpp, const
				std::string& email, optional_yield y,
				std::unique_ptr<User>* user) override;
  // 不支持通过 Swift 用户串反查用户。
  virtual int get_user_by_swift(const DoutPrefixProvider* dpp, const
				std::string& user_str, optional_yield y,
				std::unique_ptr<User>* user) override;


  // 以账户标识查库，成功时返回属性和版本。
  virtual int load_account_by_id(const DoutPrefixProvider* dpp,
				 optional_yield y,
				 std::string_view id,
				 RGWAccountInfo& info,
				 Attrs& attrs,
				 RGWObjVersionTracker& objv) override;
  // 数据库按名称检索，此实现没有把租户参数传入查询。
  virtual int load_account_by_name(const DoutPrefixProvider* dpp,
				 optional_yield y,
				 std::string_view tenant,
				 std::string_view name,
				 RGWAccountInfo& info,
				 Attrs& attrs,
				 RGWObjVersionTracker& objv) override;
  // 按邮箱读取账户信息，查库失败直接传回错误。
  virtual int load_account_by_email(const DoutPrefixProvider* dpp,
				  optional_yield y,
				  std::string_view email,
				  RGWAccountInfo& info,
				  Attrs& attrs,
				  RGWObjVersionTracker& objv) override;

  // 把独占创建标志、属性和版本传给数据库，未使用旧资料参数。
  virtual int store_account(const DoutPrefixProvider* dpp,
			  optional_yield y, bool exclusive,
			  const RGWAccountInfo& info,
			  const RGWAccountInfo* old_info,
			  const Attrs& attrs,
			  RGWObjVersionTracker& objv) override;

  // 按账户资料和版本跟踪器请求删除。
  virtual int delete_account(const DoutPrefixProvider* dpp,
			     optional_yield y,
			     const RGWAccountInfo& info,
			     RGWObjVersionTracker& objv) override;

  // 同步统计接口直接成功，未填写用量或时间。
  virtual int load_stats(const DoutPrefixProvider* dpp,
			 optional_yield y,
			 const rgw_owner& owner,
			 RGWStorageStats& stats,
			 ceph::real_time& last_synced,
			 ceph::real_time& last_updated) override { return 0; }
  // 异步统计直接返回不支持，未排队也不会调用回调。
  virtual int load_stats_async(const DoutPrefixProvider* dpp,
			       const rgw_owner& owner,
			       boost::intrusive_ptr<ReadStatsCB> cb) override { return -ENOTSUP; }
  // 不支持按所有者重置统计。
  virtual int reset_stats(const DoutPrefixProvider *dpp,
			  optional_yield y,
			  const rgw_owner& owner) override { return -ENOTSUP; }
  // 此处没有等待统计刷新完成的动作。
  virtual int complete_flush_stats(const DoutPrefixProvider* dpp,
				   optional_yield y,
				   const rgw_owner& owner) override { return 0; }

  // 通过用户表把邮箱解析为用户标识。
  virtual int load_owner_by_email(const DoutPrefixProvider* dpp,
				  optional_yield y,
				  std::string_view email,
				  rgw_owner& owner) override;

  // 角色计数不可用，输出不能当作零。
  virtual int count_account_roles(const DoutPrefixProvider* dpp,
				  optional_yield y,
				  std::string_view account_id,
				  uint32_t& count) override { return -ENOTSUP; }
  // 不支持按账户和路径分页列出角色。
  virtual int list_account_roles(const DoutPrefixProvider* dpp,
				 optional_yield y,
				 std::string_view account_id,
				 std::string_view path_prefix,
				 std::string_view marker,
				 uint32_t max_items,
				 RoleList& listing) override { return -ENOTSUP; }

  // 账户范围内的用户名查询返回不支持。
  virtual int load_account_user_by_name(const DoutPrefixProvider* dpp,
					optional_yield y,
					std::string_view account_id,
					std::string_view tenant,
					std::string_view username,
					std::unique_ptr<User>* user) override { return -ENOTSUP; }
  // 不提供账户用户总数。
  virtual int count_account_users(const DoutPrefixProvider* dpp,
				  optional_yield y,
				  std::string_view account_id,
				  uint32_t& count) override { return -ENOTSUP; }
  // 不支持分页列出账户用户。
  virtual int list_account_users(const DoutPrefixProvider* dpp,
				 optional_yield y,
				 std::string_view account_id,
				 std::string_view tenant,
				 std::string_view path_prefix,
				 std::string_view marker,
				 uint32_t max_items,
				 UserList& listing) override { return -ENOTSUP; }

  // 无法按组标识加载组属性和版本。
  virtual int load_group_by_id(const DoutPrefixProvider* dpp,
			       optional_yield y,
			       std::string_view id,
			       RGWGroupInfo& info, Attrs& attrs,
			       RGWObjVersionTracker& objv) override { return -ENOTSUP; }
  // 未实现账户内的组名查找。
  virtual int load_group_by_name(const DoutPrefixProvider* dpp,
				 optional_yield y,
				 std::string_view account_id,
				 std::string_view name,
				 RGWGroupInfo& info, Attrs& attrs,
				 RGWObjVersionTracker& objv) override { return -ENOTSUP; }
  // 不支持创建或更新用户组。
  virtual int store_group(const DoutPrefixProvider* dpp, optional_yield y,
			  const RGWGroupInfo& info, const Attrs& attrs,
			  RGWObjVersionTracker& objv, bool exclusive,
			  const RGWGroupInfo* old_info) override { return -ENOTSUP; }
  // 不执行用户组删除，返回不支持。
  virtual int remove_group(const DoutPrefixProvider* dpp, optional_yield y,
			   const RGWGroupInfo& info,
			   RGWObjVersionTracker& objv) override { return -ENOTSUP; }
  // 不能从此接口分页取得组成员。
  virtual int list_group_users(const DoutPrefixProvider* dpp,
			       optional_yield y,
			       std::string_view tenant,
			       std::string_view id,
			       std::string_view marker,
			       uint32_t max_items,
			       UserList& listing) override { return -ENOTSUP; }
  // 账户组数查询不会设置计数值。
  virtual int count_account_groups(const DoutPrefixProvider* dpp,
				   optional_yield y,
				   std::string_view account_id,
				   uint32_t& count) override { return -ENOTSUP; }
  // 不支持按路径列举账户下的组。
  virtual int list_account_groups(const DoutPrefixProvider* dpp,
				  optional_yield y,
				  std::string_view account_id,
				  std::string_view path_prefix,
				  std::string_view marker,
				  uint32_t max_items,
				  GroupList& listing) override { return -ENOTSUP; }

  // 仅凭对象键构造包装，此时尚未关联桶目录。
  virtual std::unique_ptr<Object> get_object(const rgw_obj_key& k) override;
  // 用已知桶信息在根目录下构造桶包装。
  virtual std::unique_ptr<Bucket> get_bucket(const RGWBucketInfo& i)  override;
  // 构造桶后读取目录状态和扩展属性，返回加载结果。
  virtual int load_bucket(const DoutPrefixProvider* dpp, const rgw_bucket& b,
                          std::unique_ptr<Bucket>* bucket, optional_yield y) override;
  // 扫描根目录中的非隐藏目录，按所有者筛选并受最大数量限制。
  virtual int list_buckets(const DoutPrefixProvider* dpp,
			   const rgw_owner& owner, const std::string& tenant,
			   const std::string& marker, const std::string& end_marker,
			   uint64_t max, bool need_stats, BucketList& buckets,
			   optional_yield y) override;
  // 本地驱动直接承担元数据主节点职责。
  virtual bool is_meta_master() override { return true; }
  // 借出驱动内嵌的区域，调用方无需释放。
  virtual Zone* get_zone() override { return &zone; }
  // 普通区域唯一标识接口固定返回空串。
  virtual std::string zone_unique_id(uint64_t unique_num) override { return ""; }
  // 用传入序号和秒级时间戳拼成事务标识。
  virtual std::string zone_unique_trans_id(const uint64_t unique_num) override;
  // 无论请求哪个标识都构造默认主区域组。
  virtual int get_zonegroup(const std::string& id, std::unique_ptr<ZoneGroup>* zonegroup) override;
  // 向输出列表追加本地区域标识。
  virtual int list_all_zones(const DoutPrefixProvider* dpp, std::list<std::string>& zone_ids) override;
  // 直接返回成功，未填写集群容量。
  virtual int cluster_stat(RGWClusterStat& stats) override;
  // 构造访问本地生命周期表的 SAL 包装。
  virtual std::unique_ptr<Lifecycle> get_lifecycle(void) override;
  // 当前不提供对象恢复服务。
  virtual std::unique_ptr<Restore> get_restore(void) { return nullptr; }
  // 此入口不扫描过期对象，返回假。
  virtual bool process_expired_objects(const DoutPrefixProvider *dpp, optional_yield y) override { return 0; }

  // 将请求中的单个事件包装成事件列表。
  virtual std::unique_ptr<Notification> get_notification(rgw::sal::Object* obj, rgw::sal::Object* src_obj, req_state* s,
      rgw::notify::EventType event_type, optional_yield y, const std::string* object_name=nullptr) override;
  // 已有事件列表时直接构造本地通知包装。
  virtual std::unique_ptr<Notification> get_notification(
      const DoutPrefixProvider* dpp,
      rgw::sal::Object* obj,
      rgw::sal::Object* src_obj,
      const rgw::notify::EventTypeList& event_types,
      rgw::sal::Bucket* _bucket,
      std::string& _user_id,
      std::string& _user_tenant,
      std::string& _req_id,
      optional_yield y) override;
  // 账户主题不能通过此接口分页查询。
  virtual int list_account_topics(const DoutPrefixProvider* dpp,
				  optional_yield y,
				  std::string_view account_id,
				  std::string_view marker,
				  uint32_t max_items,
				  TopicList& listing) override { return -ENOTSUP; }

  // 不支持创建持久主题队列。
  virtual int add_persistent_topic(const DoutPrefixProvider* dpp,
				   optional_yield y,
				   const std::string& topic_queue) override { return -ENOTSUP; }
  // 不支持删除持久主题队列。
  virtual int remove_persistent_topic(const DoutPrefixProvider* dpp,
				      optional_yield y,
				      const std::string& topic_queue) override { return -ENOTSUP; }

  // 返回初始化阶段建立的生命周期处理器。
  virtual RGWLC* get_rgwlc(void) override { return lc; }
  // 没有可借用的后台恢复处理器。
  virtual rgw::restore::Restore* get_rgwrestore(void) { return nullptr; }
  // 本驱动未提供协程管理器注册表。
  virtual RGWCoroutinesManagerRegistry* get_cr_registry() override { return NULL; }

  virtual int log_usage(const DoutPrefixProvider *dpp, std::map<rgw_user_bucket, RGWUsageBatch>& usage_info, optional_yield y) override { return 0; }
  virtual int log_op(const DoutPrefixProvider *dpp, std::string& oid, bufferlist& bl) override { return 0; }
  virtual int register_to_service_map(const DoutPrefixProvider *dpp, const std::string& daemon_type,
				      const std::map<std::string, std::string>& meta) override { return 0; }
  // 配额读取保持调用方原值，实际检查由配额处理器执行。
  virtual void get_quota(RGWQuota& quota) override { return ; }
  // 不覆盖桶、用户、账户和匿名请求的限速参数。
  virtual void get_ratelimit(RGWRateLimitInfo& bucket_ratelimit, RGWRateLimitInfo& user_ratelimit, RGWRateLimitInfo& account_ratelimit, RGWRateLimitInfo& anon_ratelimit) override { return; }
  // 返回成功但不改变桶的启用状态。
  virtual int set_buckets_enabled(const DoutPrefixProvider* dpp, std::vector<rgw_bucket>& buckets, bool enabled, optional_yield y) override { return 0; } // TODO: implement
  // 未填写策略处理器，调用方不能仅凭返回值使用输出。
  virtual int get_sync_policy_handler(const DoutPrefixProvider* dpp,
				      std::optional<rgw_zone_id> zone,
				      std::optional<rgw_bucket> bucket,
				      RGWBucketSyncPolicyHandlerRef* phandler,
				      optional_yield y) override { return 0; }
  // 指定源区域也没有数据同步管理器。
  virtual RGWDataSyncStatusManager* get_data_sync_manager(const rgw_zone_id& source_zone) override { return 0; }
  // 元数据分片唤醒请求不会启动后台工作。
  virtual void wakeup_meta_sync_shards(std::set<int>& shard_ids) override { return; }
  // 数据分片通知不会被排入同步队列。
  virtual void wakeup_data_sync_shards(const DoutPrefixProvider *dpp, const rgw_zone_id& source_zone, boost::container::flat_map<int, boost::container::flat_set<rgw_data_notify_entry>>& shard_ids) override { return; }
  virtual int clear_usage(const DoutPrefixProvider *dpp, optional_yield y) override { return 0; }
  virtual int read_all_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch,
			     uint32_t max_entries, bool* is_truncated,
			     RGWUsageIter& usage_iter,
			     std::map<rgw_user_bucket, rgw_usage_log_entry>& usage) override { return 0; }
  virtual int trim_all_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch, optional_yield y) override { return 0; }
  // 不支持按配置键读取二进制值。
  virtual int get_config_key_val(std::string name, bufferlist* bl) override { return -ENOTSUP; }
  // 建立枚举句柄，桶枚举另开目录流以独立维护读取位置。
  virtual int meta_list_keys_init(const DoutPrefixProvider *dpp, const std::string& section, const std::string& marker, void** phandle) override;
  // 用户按数据库标记续查，桶按目录流位置续读。
  virtual int meta_list_keys_next(const DoutPrefixProvider *dpp, void* handle, int max, std::list<std::string>& keys, bool* truncated) override;
  // 结束桶枚举时先关闭目录流，再释放句柄。
  virtual void meta_list_keys_complete(void* handle) override;
  // 对外不导出内部枚举位置。
  virtual std::string meta_get_marker(void* handle) override { return ""; }
  // 返回成功但未删除指定元数据。
  virtual int meta_remove(const DoutPrefixProvider* dpp, std::string& metadata_key, optional_yield y) override { return 0; }
  // 借出驱动保存的同步模块引用。
  virtual const RGWSyncModuleInstanceRef& get_sync_module() override { return sync_module; }
  // 主机标识固定为空，不能用于区分写入来源。
  virtual std::string get_host_id() override { return ""; }
  // 创建脚本管理包装，传入路径未用于载入包。
  virtual std::unique_ptr<LuaManager> get_lua_manager(const std::string& luarocks_path) override;
  // 按角色定义请求对象时返回空指针。
  virtual std::unique_ptr<RGWRole> get_role(std::string name,
					    std::string tenant,
					    rgw_account_id account_id,
					    std::string path="",
					    std::string trust_policy="",
					    std::string description="",
					    std::string max_session_duration_str="",
	      std::multimap<std::string,std::string> tags={}) override;
  // 角色标识查询没有可用的后端实现。
  virtual std::unique_ptr<RGWRole> get_role(std::string id) override;
  // 即使提供完整资料也不构造角色实例。
  virtual std::unique_ptr<RGWRole> get_role(const RGWRoleInfo& info) override;
  // 列举角色直接成功，结果和翻页信息保持原值。
  virtual int list_roles(const DoutPrefixProvider *dpp,
			 optional_yield y,
			 const std::string& tenant,
			 const std::string& path_prefix,
			 const std::string& marker,
			 uint32_t max_items,
			 RoleList& listing) override { return 0; }
  // 不支持持久化身份提供方配置。
  virtual int store_oidc_provider(const DoutPrefixProvider* dpp,
                                  optional_yield y,
                                  const RGWOIDCProviderInfo& info,
                                  bool exclusive,
                                  RGWObjVersionTracker* objv_tracker) override { return -ENOTSUP; }
  // 无法按租户和地址读取身份提供方。
  virtual int load_oidc_provider(const DoutPrefixProvider* dpp,
                                 optional_yield y,
                                 std::string_view tenant,
                                 std::string_view url,
                                 RGWOIDCProviderInfo& info,
                                 RGWObjVersionTracker* objv_tracker) override { return -ENOTSUP; }
  // 不支持移除指定地址的身份提供方。
  virtual int delete_oidc_provider(const DoutPrefixProvider* dpp,
				   optional_yield y,
				   std::string_view tenant,
				   std::string_view url) override { return -ENOTSUP; }
  // 枚举接口直接成功，未向输出容器添加配置。
  virtual int get_oidc_providers(const DoutPrefixProvider* dpp,
				 optional_yield y,
				 std::string_view tenant,
				 std::vector<RGWOIDCProviderInfo>& providers) override { return 0; }
  // 追加写工厂返回空指针，不能用它续写已有文件。
  virtual std::unique_ptr<Writer> get_append_writer(const DoutPrefixProvider *dpp,
				optional_yield y,
				rgw::sal::Object* obj,
				const ACLOwner& owner,
				const rgw_placement_rule *ptail_placement_rule,
				const std::string& unique_tag,
				uint64_t position,
				uint64_t *cur_accounted_size) override;
  // 普通 PUT 从这里取得原子写入器，文件要到 prepare 才创建。
  virtual std::unique_ptr<Writer> get_atomic_writer(const DoutPrefixProvider *dpp,
				optional_yield y,
				rgw::sal::Object* obj,
				const ACLOwner& owner,
				const rgw_placement_rule *ptail_placement_rule,
				uint64_t olh_epoch,
				const std::string& unique_tag) override;

  // 由本地区域参数按放置规则查询压缩类型。
  virtual const std::string& get_compression_type(const rgw_placement_rule& rule) override;
  // 此处放行所有规则，未检查目标是否已配置。
  virtual bool valid_placement(const rgw_placement_rule& rule) override { return true; } 
  // 本驱动不加载向量桶。
  int load_vector_bucket(const DoutPrefixProvider* dpp, const rgw_bucket& b,
                            std::unique_ptr<VectorBucket>* bucket, optional_yield y) override { return -ENOTSUP; }
  // 本驱动不提供向量桶分页结果。
  int list_vector_buckets(const DoutPrefixProvider* dpp,
			     const rgw_owner& owner, const std::string& ns,
			     const std::string& marker, const std::string& end_marker,
			     uint64_t max, BucketList& buckets,
			     optional_yield y) override { return -ENOTSUP; }

  // 显式释放初始化时生成的配额处理器。
  virtual void finalize(void) override;

  // 返回数据库持有的上下文指针。
  virtual CephContext* ctx(void) override { return db->ctx(); }

  virtual void register_admin_apis(RGWRESTMgr* mgr) override {}

  /* Internal APIs */
  // 直接借用根目录当前的描述符，不重新打开。
  int get_root_fd() { return root_dir->get_fd(); }
  // 用户和生命周期包装通过此指针访问同一数据库。
  rgw::store::POSIXDB* get_db() { return db.get(); }
  // 借出根目录作为桶路径的父项。
  Directory* get_root_dir() { return root_dir.get(); }
  // 返回初始化时读取的根路径。
  const std::string& get_base_path() const { return base_path; }
  // 对象发布、删除和桶列举共用此缓存实例。
  BucketCache* get_bucket_cache() { return bucket_cache.get(); }

  /* called by BucketCache layer when a new object is discovered
   * by inotify or similar */
  // 根据事件给出的桶名和条目键回查实体，用回调生成的列表记录覆盖输出。
  int mint_listing_entry(
    const std::string& bucket, rgw_bucket_dir_entry& bde /* OUT */);

  // 写入器在发布后通过此指针更新配额统计。
  RGWQuotaHandler* get_quota_handler() {return quota_handler;}
};

// 通知接口允许请求继续执行，当前没有实际投递动作。
class POSIXNotification : public StoreNotification {
protected:
public:
 // 将对象、来源和事件类型交给通用通知基类。
 POSIXNotification(Object* _obj,
		   Object* _src_obj,
		   const rgw::notify::EventTypeList& _types)
		   : StoreNotification(_obj, _src_obj, _types) {}
 ~POSIXNotification() = default;

 // 预留阶段不占用队列空间，直接成功。
 virtual int publish_reserve(const DoutPrefixProvider *dpp, RGWObjTags* obj_tags = nullptr) override { return 0; }
 // 提交阶段不投递事件，返回零不能证明订阅者收到消息。
 virtual int publish_commit(const DoutPrefixProvider* dpp, uint64_t size,
			   const ceph::real_time& mtime, const std::string& etag, const std::string& version) override { return 0; }
};

// 用户资料、属性和版本跟踪信息都通过驱动数据库访问。
class POSIXUser : public StoreUser {
private:
  // 借用驱动，用户副本仍访问原数据库。
  POSIXDriver* driver;

public:
  // 创建尚未指定用户标识的包装。
  POSIXUser(POSIXDriver* _driver) :
    StoreUser(), driver(_driver) {}
  // 已知标识时先构造查询对象，资料稍后加载。
  POSIXUser(POSIXDriver* _driver, const rgw_user& _u) :
    StoreUser(_u), driver(_driver) {}
  // 查询已返回完整资料时直接初始化基类。
  POSIXUser(POSIXDriver* _driver, const RGWUserInfo& _info) :
    StoreUser(_info), driver(_driver) {}
  virtual ~POSIXUser() = default;

  // 复制当前用户状态，副本仍绑定同一驱动。
  virtual std::unique_ptr<User> clone() override {
    return std::unique_ptr<User>(new POSIXUser(*this));
  }
  // 按用户标识重新读取资料、属性和版本。
  virtual int read_attrs(const DoutPrefixProvider* dpp, optional_yield y) override;
  // 新属性合并到局部副本，随后保存的是用户自身的属性集。
  virtual int merge_and_store_attrs(const DoutPrefixProvider* dpp, Attrs&
				    new_attrs, optional_yield y) override;
  virtual int read_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch,
                         uint64_t end_epoch, uint32_t max_entries,
                         bool* is_truncated, RGWUsageIter& usage_iter,
                         std::map<rgw_user_bucket, rgw_usage_log_entry>& usage) override { return 0; }
  virtual int trim_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch,
                         uint64_t end_epoch, optional_yield y) override { return 0; }
  // 普通写入完成时用此查询取得所有者显示名。
  virtual int load_user(const DoutPrefixProvider* dpp, optional_yield y) override;
  // 将独占标志和版本交给数据库，可选接收旧资料。
  virtual int store_user(const DoutPrefixProvider* dpp, optional_yield y, bool
			 exclusive, RGWUserInfo* old_info = nullptr) override;
  // 删除记录时同时传入当前用户的版本跟踪器。
  virtual int remove_user(const DoutPrefixProvider* dpp, optional_yield y) override;
  // 直接返回零但未设置验证结果，不能据此认定验证通过。
  virtual int verify_mfa(const std::string& mfa_str, bool* verified,
                         const DoutPrefixProvider* dpp, optional_yield y) override;
  // 不支持从用户反查所属组。
  int list_groups(const DoutPrefixProvider* dpp, optional_yield y,
                  std::string_view marker, uint32_t max_items,
                  GroupList& listing) override { return -ENOTSUP; }
};

// 桶以目录承载对象，目录属性保存桶信息，列表另从缓存读取。
class POSIXBucket : public StoreBucket {
private:
  // 借用驱动访问列表缓存和配额处理器。
  POSIXDriver* driver;
  // 保存当前桶的访问策略，设置时还要同步所有者。
  RGWAccessControlPolicy acls;
  // 分片上传使用命名空间生成隐藏目录名，发布时清除此值。
  std::optional<std::string> ns{std::nullopt};
  // 桶独占目录包装，子对象只借用它作为父目录。
  std::unique_ptr<Directory> dir;

public:
  // 从桶标识和可选命名空间计算目录位置。
  POSIXBucket(POSIXDriver *_dr, Directory* _p_dir, const rgw_bucket& _b, std::optional<std::string> _ns = std::nullopt)
    : StoreBucket(_b),
    driver(_dr),
    acls(),
    ns(_ns),
    // 先有桶名和命名空间才能生成实际路径分量。
    dir(std::make_unique<Directory>(get_fname(), _p_dir, _dr->ctx()))
    { }

  // 已有目录实体时直接接管，保留其动态布局。
  POSIXBucket(POSIXDriver *_dr, std::unique_ptr<Directory> _this_dir, const rgw_bucket& _b, std::optional<std::string> _ns = std::nullopt)
    : StoreBucket(_b),
    driver(_dr),
    acls(),
    ns(_ns),
    // 转移目录所有权，避免重复打开同一路径。
    dir(std::move(_this_dir))
    { }

  // 已知完整桶信息时构造普通桶目录。
  POSIXBucket(POSIXDriver *_dr, Directory* _p_dir, const RGWBucketInfo& _i)
    : StoreBucket(_i),
    driver(_dr),
    acls(),
    ns(),
    dir(std::make_unique<Directory>(get_fname(), _p_dir, _dr->ctx()))
    { }

  // 复制桶元数据、访问策略和命名空间，驱动仍共享。
  POSIXBucket(const POSIXBucket& _b) :
    StoreBucket(_b),
    driver(_b.driver),
    acls(_b.acls),
    ns(_b.ns)
    {
      // 通过虚函数克隆目录，保留分片目录等特殊布局。
      dir = _b.dir->clone_dir();
    }

  // 桶释放目录包装时不删除磁盘上的桶。
  virtual ~POSIXBucket() { }

  // 将当前桶绑定到对象，使后续路径查找有父目录。
  virtual std::unique_ptr<Object> get_object(const rgw_obj_key& key) override;
  // 桶缓存锁内检查并按需扫描，解锁后按版本可见性、命名空间、前缀和分隔符筛选列表。
  virtual int list(const DoutPrefixProvider* dpp, ListParams&, int,
		   ListResults&, optional_yield y) override;
  // 新属性覆盖同名桶属性后写回目录。
  virtual int merge_and_store_attrs(const DoutPrefixProvider* dpp,
				    Attrs& new_attrs, optional_yield y) override;
  // 目录删除成功后使整个桶的列表缓存失效。
  virtual int remove(const DoutPrefixProvider* dpp, bool delete_children,
		     optional_yield y) override;
  // 绕过垃圾收集时直接要求递归删除目录。
  virtual int remove_bypass_gc(int concurrent_max,
			       bool keep_index_consistent,
			       optional_yield y,
			       const DoutPrefixProvider *dpp) override;
  // 汇集创建参数，启用对象锁时同时开启版本控制。
  virtual int create(const DoutPrefixProvider* dpp,
		     const CreateParams& params,
		     optional_yield y) override;
  // 拒绝点开头的桶名，解码返回布尔值，失败时不会进入只检查负值的回退分支。
  virtual int load_bucket(const DoutPrefixProvider* dpp, optional_yield y) override;
  // 借出内存中的桶访问策略。
  virtual RGWAccessControlPolicy& get_acl(void) override { return acls; }
  // 编码策略并同步桶所有者，再写回目录属性。
  virtual int set_acl(const DoutPrefixProvider* dpp, RGWAccessControlPolicy& acl,
		      optional_yield y) override;
  // 遍历非隐藏项，向主类别累加对象数和逻辑字节数。
  virtual int read_stats(const DoutPrefixProvider *dpp, optional_yield y,
			 const bucket_index_layout_generation& idx_layout,
			 int shard_id, std::string* bucket_ver, std::string* master_ver,
			 std::map<RGWObjCategory, RGWStorageStats>& stats,
			 std::string* max_marker = nullptr,
			 bool* syncstopped = nullptr) override;
  // 异步接口直接成功，没有安排任务或触发完成回调。
  virtual int read_stats_async(const DoutPrefixProvider *dpp,
			       const bucket_index_layout_generation& idx_layout,
			       int shard_id, boost::intrusive_ptr<ReadStatsCB> ctx) override;
  // 未向所有者统计同步桶用量。
  virtual int sync_owner_stats(const DoutPrefixProvider *dpp, optional_yield y,
                               RGWBucketEnt* ent) override;
  // 返回零且不按对象数调整分片。
  virtual int check_bucket_shards(const DoutPrefixProvider* dpp,
                                  uint64_t num_objs, optional_yield y) override;
  // 更换所有者接口没有修改桶信息。
  virtual int chown(const DoutPrefixProvider* dpp,
                    const rgw_owner& new_owner,
                    const std::string& new_owner_name,
                    optional_yield y) override;
  // 先设置目录修改时间再写属性，第二步失败时修改时间可能已变。
  virtual int put_info(const DoutPrefixProvider* dpp, bool exclusive,
                       ceph::real_time mtime, optional_yield y) override;
  // 忽略未完成上传的目录前缀，遇到其他项返回 -ENOTEMPTY。
  virtual int check_empty(const DoutPrefixProvider* dpp, optional_yield y) override;
  // 仅检查大小时对象增量为零，否则按增加一个对象和指定字节数检查。
  virtual int check_quota(const DoutPrefixProvider *dpp, RGWQuota& quota, uint64_t obj_size, optional_yield y, bool check_size_only = false) override;
  // 重新打开并读取目录属性，未使用传入时间做条件判断。
  virtual int try_refresh_info(const DoutPrefixProvider* dpp, ceph::real_time* pmtime, optional_yield y) override;
  virtual int read_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch,
			 uint64_t end_epoch, uint32_t max_entries, bool* is_truncated,
			 RGWUsageIter& usage_iter, std::map<rgw_user_bucket, rgw_usage_log_entry>& usage) override;
  virtual int trim_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch, optional_yield y) override;
  // 直接返回零，实际删除列表项由对象删除路径调用缓存完成。
  virtual int remove_objs_from_index(const DoutPrefixProvider *dpp, std::list<rgw_obj_index_key>& objs_to_unlink) override;
  // 不比较已有统计与重新计算的统计。
  virtual int check_index(const DoutPrefixProvider *dpp, optional_yield y,
                          std::map<RGWObjCategory, RGWStorageStats>& existing_stats,
                          std::map<RGWObjCategory, RGWStorageStats>& calculated_stats) override;
  // 此接口不会触发目录扫描或重建列表缓存。
  virtual int rebuild_index(const DoutPrefixProvider *dpp, optional_yield y) override;
  // 不保存传入的索引标签超时值。
  virtual int set_tag_timeout(const DoutPrefixProvider *dpp, optional_yield y, uint64_t timeout) override;
  // 返回成功但未清除桶实例。
  virtual int purge_instance(const DoutPrefixProvider* dpp, optional_yield y) override;

  // 返回携带独立目录包装的桶副本。
  virtual std::unique_ptr<Bucket> clone() override {
    return std::make_unique<POSIXBucket>(*this);
  }

  // 用对象名和可选上传标识定位一次分片上传。
  virtual std::unique_ptr<MultipartUpload> get_multipart_upload(
				const std::string& oid,
				std::optional<std::string> upload_id=std::nullopt,
				ACLOwner owner={}, ceph::real_time mtime=real_clock::now()) override;
  // 只扫描上传目录前缀，跳过无法读取信息的上传，达到上限后停止。
  virtual int list_multiparts(const DoutPrefixProvider *dpp,
			      const std::string& prefix,
			      std::string& marker,
			      const std::string& delim,
			      const int& max_uploads,
			      std::vector<std::unique_ptr<MultipartUpload>>& uploads,
			      std::map<std::string, bool> *common_prefixes,
			      bool *is_truncated, optional_yield y) override;
  // 批量中止接口直接成功，未逐个删除上传目录。
  virtual int abort_multiparts(const DoutPrefixProvider* dpp,
			       CephContext* cct, optional_yield y) override;

  /* Internal APIs */
  // 创建目录后写入桶属性，写失败时目录可能已存在。
  int create(const DoutPrefixProvider *dpp, optional_yield y, bool* existed);
  // 借出目录供对象创建和查找子项。
  Directory* get_dir() { return dir.get(); }
  // 尝试打开后返回描述符，打开错误未单独传出。
  int get_dir_fd(const DoutPrefixProvider *dpp) { dir->open(dpp); return dir->get_fd(); }
  /* TODO dang Escape the bucket name for file use */
  // 将桶名和可选命名空间转换成目录名。
  std::string get_fname();
  // 返回命名空间副本，空值表示未指定。
  std::optional<std::string> get_ns() { return ns; }
  // 完成上传时移除隐藏命名空间，有实例号则将目录移入版本目录。
  int rename(const DoutPrefixProvider* dpp, optional_yield y, Object* target_obj);

  /* enumerate all entries by callback, in any order */
  // 从目录实体开始扫描，回调顺序由目录遍历决定。
  int fill_cache(const DoutPrefixProvider* dpp, optional_yield y, fill_cache_cb_t& cb);
  
private:
  // 清理不再保留的旧属性，再把编码后的桶信息和当前属性写入目录。
  int write_attrs(const DoutPrefixProvider *dpp, optional_yield y);
}; /* POSIXBucket */

// 分片完成时把总片数写入清单，读请求据此返回片数。
struct POSIXManifest {
  // 初始负值代表尚未设置，读取方只采用正数。
  int64_t  multipart_part_count{-1};

  // 以第一版格式封装清单属性。
  void encode(bufferlist &bl) const {
    ENCODE_START(1, 1, bl);
    // 清单只记录片数，各片长度另从文件状态取得。
    encode(multipart_part_count, bl);
    ENCODE_FINISH(bl);
  }

  // 读取对象属性时按清单版本还原片数。
  void decode(bufferlist::const_iterator &bl) {
    DECODE_START(1, bl);
    // 解码保留有符号值，由读操作判断是否可用。
    decode(multipart_part_count, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(POSIXManifest);

// 将 SAL 对象键和缓存状态映射到具体文件系统实体，按需创建或查找实体。
class POSIXObject : public StoreObject {
public:
private:
  // 借用驱动查询用户、更新配额和维护桶列表。
  POSIXDriver* driver;
  // 对象访问策略保存在包装内，设置它不会自动写扩展属性。
  RGWAccessControlPolicy acls;
  // 独占本次操作选定的实体，尚未查找或构造时为空。
  std::unique_ptr<FSEnt> ent;
  // 此表未用于当前分片读取，偏移换算使用 MPDirectory 自己的长度表。
  std::map<std::string, int64_t> parts;
  // 供删除操作取回实例号及是否创建或移除删除标记。
  DeleteResult del_result;

public:
  // 读操作先检查请求条件，再按范围向调用方提供正文。
  struct POSIXReadOp : ReadOp {
    // 借用源对象及其已打开的实体，读操作不延长源对象寿命。
    POSIXObject* source;

    // 绑定源对象，实际查询推迟到准备阶段。
    POSIXReadOp(POSIXObject* _source) :
      source(_source) {}
    virtual ~POSIXReadOp() = default;

    // 获取状态和属性，缺少 ETag 时尝试生成，再检查时间和标签条件。
    virtual int prepare(optional_yield y, const DoutPrefixProvider* dpp) override;
    // 实现将第二个参数加一当作读取长度，未扣除起始偏移。
    virtual int read(int64_t ofs, int64_t left, bufferlist& bl, optional_yield y,
		     const DoutPrefixProvider* dpp) override;
    // 按含末字节的区间循环读取，读到零字节停止，回调失败立即返回。
    virtual int iterate(const DoutPrefixProvider* dpp, int64_t ofs, int64_t end,
			RGWGetDataCB* cb, optional_yield y) override;
    // 对象不存在返回 -ENOENT，读取属性失败或缺键返回 -ENODATA。
    virtual int get_attr(const DoutPrefixProvider* dpp, const char* name,
			 bufferlist& dest, optional_yield y) override;
  };

  // 将对象删除结果转交给 SAL 的删除请求。
  struct POSIXDeleteOp : DeleteOp {
    // 借用保存路径和删除结果的源对象。
    POSIXObject* source;

    // 构造时仅绑定对象，不触碰目录项。
    POSIXDeleteOp(POSIXObject* _source) :
      source(_source) {}
    virtual ~POSIXDeleteOp() = default;

    // 删除接口返回成功后才把版本结果复制到操作对象。
    virtual int delete_obj(const DoutPrefixProvider* dpp, optional_yield y, uint32_t flags) override;
  };

  // 仅绑定对象键，访问文件系统前还需关联桶。
  POSIXObject(POSIXDriver *_dr, const rgw_obj_key& _k)
    : StoreObject(_k),
    driver(_dr),
    acls()
    {}

  // 从桶取得对象时一并保存桶引用，供定位和判断版本策略。
  POSIXObject(POSIXDriver* _driver, const rgw_obj_key& _k, Bucket* _b) :
    StoreObject(_k, _b),
    driver(_driver),
    acls()
    {}

  // 复制基类和驱动指针，新包装需要重新取得文件系统实体。
  POSIXObject(const POSIXObject& _o) :
    StoreObject(_o),
    driver(_o.driver)
  {}

  // 析构时尝试关闭实体，关闭错误无法从析构函数返回。
  virtual ~POSIXObject() { close(); }

  // 查无对象视为已删除，实体删除的返回值未检查就继续移除缓存项并更新配额。
  virtual int delete_object(const DoutPrefixProvider* dpp,
			    optional_yield y,
			    uint32_t flags,
			    std::list<rgw_obj_index_key>* remove_objs,
			    RGWObjVersionTracker* objv) override;
  // 跨对象先复制实体再按模式合并属性，需要加密处理或目标条件时返回未实现。
  virtual int copy_object(const ACLOwner& owner,
               const rgw_user& remote_user,
               req_info* info, const rgw_zone_id& source_zone,
               rgw::sal::Object* dest_object, rgw::sal::Bucket* dest_bucket,
               rgw::sal::Bucket* src_bucket,
               const rgw_placement_rule& dest_placement,
               ceph::real_time* src_mtime, ceph::real_time* mtime,
               const ceph::real_time* mod_ptr, const ceph::real_time* unmod_ptr,
               bool high_precision_time,
               const char* if_match, const char* if_nomatch,
               const char* dest_if_match, const char* dest_if_nomatch,
               AttrsMod attrs_mod, bool copy_if_newer, Attrs& attrs,
               RGWObjCategory category, uint64_t olh_epoch,
               boost::optional<ceph::real_time> delete_at,
               std::string* version_id, std::string* tag, std::string* etag,
               void (*progress_cb)(off_t, void *), void* progress_data,
               rgw::sal::DataProcessorFactory* dp_factory,
               const DoutPrefixProvider* dpp, optional_yield y) override;
  // 返回当前包装的策略引用。
  virtual RGWAccessControlPolicy& get_acl(void) override { return acls; }
  // 只替换内存策略，返回零不表示属性已经写入文件。
  virtual int set_acl(const RGWAccessControlPolicy& acl) override { acls = acl; return 0; }

  // 已完成对象不支持此枚举入口，上传期间另由上传对象列片。
  /** If multipart, enumerate (a range [marker..marker+[min(max_parts, parts_count-1)] of) parts of the object */
  virtual int list_parts(const DoutPrefixProvider* dpp, CephContext* cct,
			 int max_parts, int marker, int* next_marker,
			 bool* truncated, list_parts_each_t&& each_func,
			 optional_yield y) override;

  // 同步状态查询固定返回假，未按修改时间检查进度。
  bool is_sync_completed(const DoutPrefixProvider* dpp, optional_yield y,
                         const ceph::real_time& obj_mtime) override;
  // 先查实体状态再加载属性，未单独处理跟随逻辑头的参数。
  virtual int load_obj_state(const DoutPrefixProvider* dpp, optional_yield y, bool follow_olh = true) override;
  // 跳过布局属性的外部改动，更新内存属性后调用写回，但未传出写回错误。
  virtual int set_obj_attrs(const DoutPrefixProvider* dpp, Attrs* setattrs,
			    Attrs* delattrs, optional_yield y, uint32_t flags) override;
  // 打开现有实体并读取扩展属性，按读取结果设置属性有效位。
  virtual int get_obj_attrs(optional_yield y, const DoutPrefixProvider* dpp) override;
  // 更新内存中的单个键，再写回属性集并返回写入结果。
  virtual int modify_obj_attrs(const char* attr_name, bufferlist& attr_val,
			       optional_yield y, const DoutPrefixProvider* dpp,
			       uint32_t flags = rgw::sal::FLAG_LOG_OP) override;
  // 先从内存移除，再删除磁盘属性，后一步失败时内存已经改变。
  virtual int delete_obj_attrs(const DoutPrefixProvider* dpp, const char* attr_name,
			       optional_yield y) override;
  // 删除时间缺失或解码失败时判为未过期，只有非零时间已到才判为过期。
  virtual bool is_expired() override;
  // 将新生成的实例名写入对象键，供版本写入定位。
  virtual void gen_rand_obj_instance_name() override;
  // 生成绑定此对象的分片串行化接口，实际检查只设置本地状态。
  virtual std::unique_ptr<MPSerializer> get_serializer(const DoutPrefixProvider *dpp, optional_yield y,
						       const std::string& lock_name) override;
  // 不支持把已有对象迁移到其他放置规则。
  virtual int transition(Bucket* bucket,
			 const rgw_placement_rule& placement_rule,
			 const real_time& mtime,
			 uint64_t olh_epoch,
			 const DoutPrefixProvider* dpp,
			 optional_yield y,
                         uint32_t flags) override;
  // 云端迁移返回未实现，不更新本地实体。
  virtual int transition_to_cloud(Bucket* bucket,
			 rgw::sal::PlacementTier* tier,
			 rgw_bucket_dir_entry& o,
			 std::set<std::string>& cloud_targets,
			 CephContext* cct,
			 bool update_object,
			 const DoutPrefixProvider* dpp,
			 optional_yield y) override;
  // 云端恢复返回未实现，不会启动后台恢复。
  virtual int restore_obj_from_cloud(Bucket* bucket,
			   rgw::sal::PlacementTier* tier,
			   CephContext* cct,
			   std::optional<uint64_t> days,
		           bool& in_progress,
			   uint64_t& size,
			   const DoutPrefixProvider* dpp,
			   optional_yield y) override;
  // 直接按两份放置规则的相等运算判断。
  virtual bool placement_rules_match(rgw_placement_rule& r1, rgw_placement_rule& r2) override;
  virtual int dump_obj_layout(const DoutPrefixProvider *dpp, optional_yield y, Formatter* f) override;
  // Swift 恢复入口直接成功，未设置是否已恢复。
  virtual int swift_versioning_restore(const ACLOwner& owner, const rgw_user& remote_user, bool& restored,
				       const DoutPrefixProvider* dpp, optional_yield y) override;
  // Swift 版本复制入口未创建副本。
  virtual int swift_versioning_copy(const ACLOwner& owner, const rgw_user& remote_user,
				    const DoutPrefixProvider* dpp, optional_yield y) override;
  // 返回借用本对象的读操作，调用方持有操作对象。
  virtual std::unique_ptr<ReadOp> get_read_op() override;
  // 删除操作通过本对象取回版本删除结果。
  virtual std::unique_ptr<DeleteOp> get_delete_op() override;
  // 按键读取映射直接成功，未填充属性值。
  virtual int omap_get_vals_by_keys(const DoutPrefixProvider *dpp, const std::string& oid,
				    const std::set<std::string>& keys,
				    Attrs* vals) override;
  // 映射写入不检查键是否存在，也未保存值。
  virtual int omap_set_val_by_key(const DoutPrefixProvider *dpp, const std::string& key,
				  bufferlist& val, bool must_exist, optional_yield y) override;
  // 按版本文件名调用 fchownat，当前固定使用零号用户和组且不跟随链接。
  virtual int chown(const DoutPrefixProvider* dpp,
                    const rgw_owner& new_owner,
                    const std::string& new_owner_name,
                    optional_yield y);
  // 复制对象包装时不共享活动文件描述符。
  virtual std::unique_ptr<Object> clone() override {
    return std::unique_ptr<Object>(new POSIXObject(*this));
  }

  // 借出已选实体，尚未解析时可能为空。
  FSEnt* get_fsent() { return ent.get(); }
  // 允许创建时才在查找失败后按桶版本策略建实体，临时标志传给创建操作。
  int open(const DoutPrefixProvider *dpp, bool create = false, bool temp_file = false);
  // 已有实体时转交关闭结果，空实体直接成功。
  int close();
  // 将字节偏移和正文交给已准备的实体，这一步不更新列表。
  int write(int64_t ofs, bufferlist& bl, const DoutPrefixProvider* dpp, optional_yield y);
  // 把当前对象状态中的属性集写入所选实体。
  int write_attrs(const DoutPrefixProvider* dpp, optional_yield y);
  // 先发布名字再打开并查询状态，随后尝试更新已有桶缓存，未检查回填返回值。
  int link_temp_file(const DoutPrefixProvider* dpp, optional_yield y);
  // 在带版本的文件名前加点并附随机后缀，供挂名和改名之间使用。
  std::string gen_temp_fname();
  // 按调用位置决定文件名是否包含实例号，命名空间对象另加隐藏前缀。
  const std::string get_fname(bool use_version);
  // 查询错误会清除存在位，此布尔接口无法区分缺失与其他失败。
  bool check_exists(const DoutPrefixProvider* dpp) { stat(dpp); return state.exists; }
  // 从属性解出所有者再查用户，用户加载错误未传出。
  int get_owner(const DoutPrefixProvider *dpp, optional_yield y, std::unique_ptr<User> *owner);
  // 若源键指定了实例，复制时用该实例号构造目标文件名。
  int copy(const DoutPrefixProvider *dpp, optional_yield y, POSIXBucket *sb,
           POSIXBucket *db, POSIXObject *dobj);
  // 从无额外标志开始，由具体实体决定回调产生一项还是多项。
  int fill_cache(const DoutPrefixProvider *dpp, optional_yield y, fill_cache_cb_t& cb);
  // 在版本目录找到已发布的实例，再把同名链接切到该实例。
  int set_cur_version(const DoutPrefixProvider *dpp);
  // 按需解析实体，补上当前实例号并把逻辑大小和修改时间带回 SAL。
  int stat(const DoutPrefixProvider *dpp);
  // 已绑定实体时直接复用，否则按布局构造包装，此时还未创建文件。
  int make_ent(ObjectType type);
  // 必须已关联桶，版本布局由桶的版本状态决定。
  bool versioned() { return bucket->versioned(); }
  // 按值传出删除结果，供删除操作保存。
  DeleteResult get_result() {return del_result;}

protected:
  // 这里的第二个参数表示剩余字节数，缺少实体时返回 -ENOENT。
  int read(int64_t ofs, int64_t end, bufferlist& bl, const DoutPrefixProvider* dpp, optional_yield y);
  // 读请求遇到缺失标签时调用普通正文摘要生成路径。
  int generate_attrs(const DoutPrefixProvider* dpp, optional_yield y);
private:
  // 此入口直接成功，分片组合标签实际由上传完成操作生成。
  int generate_mp_etag(const DoutPrefixProvider* dpp, optional_yield y);
  // 分段读取正文计算 MD5，将十六进制标签加入属性并写回。
  int generate_etag(const DoutPrefixProvider* dpp, optional_yield y);
  // 此入口未填写键，实际实例号由状态查询从实体取得。
  int get_cur_version(const DoutPrefixProvider *dpp, rgw_obj_key &key);
};

// 上传记录把目标对象、上传标识和完成时仍需的配置一起保存。
struct POSIXMPObj {
  // 最终对象名，构造上传目录名时还要附加上传标识。
  std::string oid;
  // 区分同一对象名下的多次上传。
  std::string upload_id;
  // 保存发起上传时设置的所有者。
  ACLOwner owner;
  // 记录目标放置、校验方式及对象保留和法律保留信息。
  multipart_upload_info upload_info;
  // 上传元数据名由对象名和可选上传标识组成。
  std::string meta;

  // 优先使用显式标识，否则尝试从已有元数据名恢复上传。
  POSIXMPObj(POSIXDriver* driver, const std::string& _oid,
	     std::optional<std::string> _upload_id, ACLOwner& _owner) {
    // 可选值存在且非空才作为明确指定的上传标识。
    if (_upload_id && !_upload_id->empty()) {
      // 直接采用给定对象名，即使名字中有点也不拆分。
      init(_oid, *_upload_id, _owner);
    // 未提供有效标识时才尝试按最后一个点拆分。
    } else if (!from_meta(_oid, _owner)) {
      // 无法拆分才生成新的上传标识。
      init_gen(driver, _oid, _owner);
    }
  }
  // 为新上传和从目录名恢复的上传统一组装名称。
  void init(const std::string& _oid, const std::string& _upload_id, ACLOwner& _owner) {
    // 空对象名不能作为上传记录的前缀。
    if (_oid.empty()) {
      // 清除旧名称后提前返回，保留原有所有者和上传配置。
      clear();
      return;
    }
    // 保存独立的对象名，供完成时定位目标。
    oid = _oid;
    // 保留原始上传标识供请求匹配。
    upload_id = _upload_id;
    // 将调用方的所有者资料复制进上传记录。
    owner = _owner;
    // 先以对象名作为元数据名的主体。
    meta = oid;
    // 无标识时不额外追加分隔符。
    if (!upload_id.empty())
      // 使用最后一个点分隔对象名和上传标识。
      meta += "." + upload_id;
  }
  // 在上传标识前缀后附加随机字符，再走统一初始化。
  void init_gen(POSIXDriver* driver, const std::string& _oid, ACLOwner& _owner);
  // 从复合名恢复上传，能找到分隔符就进入初始化流程。
  bool from_meta(const std::string& meta, ACLOwner& _owner) {
    // 记录名称长度，用于计算末段范围。
    int end_pos = meta.length();
    // 从尾部找点，保留对象名内部的其他点。
    int mid_pos = meta.rfind('.', end_pos - 1); // <key>.<upload_id>
    // 没有分隔符时让构造方改走生成路径。
    if (mid_pos < 0)
      return false;
    // 分隔符之前的完整前缀作为对象名。
    oid = meta.substr(0, mid_pos);
    // 末段作为上传标识，此处允许空后缀。
    upload_id = meta.substr(mid_pos + 1, end_pos - mid_pos - 1);
    // 重新组装元数据名称并记录传入的所有者。
    init(oid, upload_id, _owner);
    return true;
  }
  // 只清空三个名称字段，上传配置仍保留。
  void clear() {
    oid = "";
    meta = "";
    upload_id = "";
  }
  // 将上传上下文编码到元数据对象的扩展属性。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    // 先保存目标对象名和上传标识以区分并发上传。
    encode(oid, bl);
    encode(upload_id, bl);
    // 持久化所有者，供重新加载上传记录时恢复。
    encode(owner, bl);
    // 保留后续分片请求需要的放置和校验设置。
    encode(upload_info, bl);
    // 复合名也单独保存，解码无需重新拆分。
    encode(meta, bl);
    ENCODE_FINISH(bl);
  }

  // 按第一版字段顺序恢复上传上下文。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    // 先取回目标及本次上传标识。
    decode(oid, bl);
    decode(upload_id, bl);
    // 还原记录中的所有者资料。
    decode(owner, bl);
    // 读回放置规则、校验和保留配置。
    decode(upload_info, bl);
    // 直接沿用编码时保存的复合名。
    decode(meta, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(POSIXMPObj)

// 单片属性保存完成校验所需的信息，片长另从文件状态取得。
struct POSIXUploadPartInfo {
  // 写入器完成时填入片号，列片时以此为键。
  uint32_t num{0};
  // 完成上传时与客户端对应片号的标签比较。
  std::string etag;
  // 保存写入器收到的分片修改时间。
  ceph::real_time mtime;
  // 第二版起可附带校验和，未提供时保持空值。
  std::optional<rgw::cksum::Cksum> cksum;

  // 按第二版写入并保留第一版可识别的字段前缀。
  void encode(bufferlist& bl) const {
    ENCODE_START(2, 1, bl);
    // 先写片号，加载后用于排序和翻页。
    encode(num, bl);
    // 保留分片标签以便组合最终标签。
    encode(etag, bl);
    // 记录该片的时间供列片返回。
    encode(mtime, bl);
    // 将可选校验和追加在旧字段之后。
    encode(cksum, bl);
    ENCODE_FINISH(bl);
  }
  // 兼容读取尚无校验和字段的旧分片属性。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START_LEGACY_COMPAT_LEN(2, 1, 1, bl);
    // 先还原两版共有的片号、标签和时间。
    decode(num, bl);
    decode(etag, bl);
    decode(mtime, bl);
    // 第一版没有尾部校验和，不能继续从缓冲区读取。
    if (struct_v > 1) {
      // 新版记录同时恢复校验和是否存在及其内容。
      decode(cksum, bl);
    }
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(POSIXUploadPartInfo)

class POSIXMultipartUpload;

// 将单个分片文件的状态和已解码属性提供给完成操作。
class POSIXMultipartPart : public StoreMultipartPart {
protected:
  // 缓存从分片扩展属性读取的片号、标签和校验信息。
  POSIXUploadPartInfo info;
  // 借用所属上传对象访问隐藏目录。
  POSIXMultipartUpload* upload;
  // 持有分片文件包装，首次加载时才构造。
  std::unique_ptr<File> part_file;

public:
  // 初始化只关联上传对象，调用访问器前需成功加载。
  POSIXMultipartPart(POSIXMultipartUpload* _upload) :
    upload(_upload) {}
  virtual ~POSIXMultipartPart() = default;

  // 返回属性中保存的片号，供上传对象建立有序表。
  virtual uint32_t get_num() { return info.num; }
  // 从文件快照读取字节数，供最小片长检查和累计计费。
  virtual uint64_t get_size() { return part_file->get_size(); }
  // 借出已存标签，完成上传时逐片核对。
  virtual const std::string& get_etag() { return info.etag; }
  // 返回分片记录中的修改时间引用。
  virtual ceph::real_time& get_mtime() { return info.mtime; }
  // 保留可选状态，区分没有校验和与有校验值。
  virtual const std::optional<rgw::cksum::Cksum>& get_cksum() {
    return info.cksum;
  }

  // 首次加载时查文件状态并解码属性，解码返回假不会触发负值错误分支。
  int load(const DoutPrefixProvider* dpp, optional_yield y, POSIXDriver* driver,
	   rgw_obj_key& key);

  // 上传管理对象可直接访问分片内部记录。
  friend class POSIXMultipartUpload;
};

// 一次上传用隐藏目录暂存元数据和各片，完成时整体改名。
class POSIXMultipartUpload : public StoreMultipartUpload {
protected:
  // 借用驱动取得上下文和目录访问能力。
  POSIXDriver* driver;
  // 保存可从元数据对象恢复的上传身份和配置。
  POSIXMPObj mp_obj;
  // 保存构造方传入的上传时间，与各片修改时间分开。
  ceph::real_time mtime;
  // 独占包装隐藏目录的桶对象，供列片、删除和最终改名。
  std::unique_ptr<rgw::sal::POSIXBucket> shadow;

public:
  // 绑定目标桶并解析上传身份，隐藏目录按需加载。
  POSIXMultipartUpload(POSIXDriver* _driver, Bucket* _bucket, const std::string& _oid,
		       std::optional<std::string> _upload_id, ACLOwner _owner,
		       ceph::real_time _mtime) :
    StoreMultipartUpload(_bucket), driver(_driver),
    // 由上传记录区分已有上传和需要生成标识的新上传。
    mp_obj(driver, _oid, _upload_id, _owner), mtime(_mtime) {}
  virtual ~POSIXMultipartUpload() = default;

  // 返回定位隐藏目录和元数据对象的复合名。
  virtual const std::string& get_meta() const override { return mp_obj.meta; }
  // 取得不含上传标识的最终对象名。
  virtual const std::string& get_key() const override { return mp_obj.oid; }
  // 借出本次上传标识供后续分片请求使用。
  virtual const std::string& get_upload_id() const override { return mp_obj.upload_id; }
  // 所有者来自当前上传记录。
  virtual const ACLOwner& get_owner() const override { return mp_obj.owner; }
  // 返回上传级时间，列片时另查单片属性。
  virtual ceph::real_time& get_mtime() override { return mtime; }
  // 构造元数据对象，并将已有保留设置带入其内存属性。
  virtual std::unique_ptr<rgw::sal::Object> get_meta_obj() override;

  // 创建上传目录和元数据文件，把放置及校验配置编码进属性。
  virtual int init(const DoutPrefixProvider* dpp, optional_yield y, ACLOwner& owner, rgw_placement_rule& dest_placement, rgw::sal::Attrs& attrs) override;
  // 从片号标记后多请求一项，跳过加载报错的项，用最后成功加载的片号续查。
  virtual int list_parts(const DoutPrefixProvider* dpp, CephContext* cct,
			 int num_parts, int marker,
			 int* next_marker, bool* truncated, optional_yield y,
			 bool assume_unsorted = false) override;
  // 递归删除上传目录，当前未把目录删除错误传给调用方。
  virtual int abort(const DoutPrefixProvider* dpp, CephContext* cct, optional_yield y) override;
  // 校验片数、片号、标签和非末片大小后写清单并改名，版本桶还需切换链接。
  virtual int complete(const DoutPrefixProvider* dpp,
		       optional_yield y, CephContext* cct,
		       std::map<int, std::string>& part_etags,
		       std::list<rgw_obj_index_key>& remove_objs,
		       uint64_t& accounted_size, bool& compressed,
		       RGWCompressionInfo& cs_info, off_t& ofs,
		       std::string& tag, ACLOwner& owner,
		       uint64_t olh_epoch,
		       rgw::sal::Object* target_obj,
		       prefix_map_t& processed_prefixes,
           const char *if_match = nullptr,
           const char *if_nomatch = nullptr) override;
  // 不支持通过此入口清理孤立分片。
  virtual int cleanup_orphaned_parts(const DoutPrefixProvider *dpp,
                                     CephContext *cct, optional_yield y,
                                     const rgw_obj& obj,
                                     std::list<rgw_obj_index_key>& remove_objs,
                                     prefix_map_t& processed_prefixes) override;
  // 按需读取元数据属性，返回的放置规则指针指向上传记录内部。
  virtual int get_info(const DoutPrefixProvider *dpp, optional_yield y,
		       rgw_placement_rule** rule, rgw::sal::Attrs* attrs) override;

  // 按片号生成补零文件名，为该片构造独立写入器。
  virtual std::unique_ptr<Writer> get_writer(const DoutPrefixProvider *dpp,
			  optional_yield y,
			  rgw::sal::Object* _head_obj,
			  const ACLOwner& owner,
			  const rgw_placement_rule *ptail_placement_rule,
			  uint64_t part_num,
			  const std::string& part_num_str) override;

  // 借出上传目录的桶包装，未加载时可能为空。
  POSIXBucket* get_shadow() { return shadow.get(); }
private:
  // 在编码后的复合名前加隐藏的分片命名空间前缀。
  std::string get_fname();
  // 首次绑定隐藏目录，只有允许创建且加载返回 -ENOENT 时才建目录。
  int load(const DoutPrefixProvider *dpp, bool create=false);
};

// 普通 PUT 分为准备临时实体、写正文和发布对象名三个阶段。
class POSIXAtomicWriter : public StoreWriter {
private:
  // 借用驱动查询所有者并更新桶配额。
  POSIXDriver* driver;
  // 完成时读取所有者标识并补充显示名，引用须保持有效。
  const ACLOwner& owner;
  // 保存尾部放置参数，本地写入路径未据此分配文件。
  const rgw_placement_rule *ptail_placement_rule;
  // 保留接口传入的逻辑头时期值，当前链接更新未比较该值。
  uint64_t olh_epoch;
  // 借用请求标签，临时文件名由对象另行生成。
  const std::string& unique_tag;
  // 请求持有目标对象，临时文件描述符归其实体管理。
  POSIXObject* obj;

public:
  // 写入器绑定请求上下文和目标，构造时不改动对象名称。
  POSIXAtomicWriter(const DoutPrefixProvider *dpp,
                    optional_yield y,
		    rgw::sal::Object* _head_obj,
                    POSIXDriver* _driver,
                    const ACLOwner& _owner,
                    const rgw_placement_rule *_ptail_placement_rule,
                    uint64_t _olh_epoch,
                    const std::string& _unique_tag) :
    StoreWriter(dpp, y),
    driver(_driver),
    owner(_owner),
    ptail_placement_rule(_ptail_placement_rule),
    olh_epoch(_olh_epoch),
    unique_tag(_unique_tag),
    // 工厂调用方须传入与此驱动匹配的 POSIX 对象。
    obj(static_cast<POSIXObject*>(_head_obj)) {}
  // 写入器析构不主动发布文件，描述符随目标实体收尾。
  virtual ~POSIXAtomicWriter() = default;

  // 按桶版本状态选择实体，读取旧属性和关闭的错误未检查，随后请求临时创建。
  virtual int prepare(optional_yield y) override;
  // 按字节偏移同步写入，末次空缓冲也走写路径，不触发改名或文件同步。
  virtual int process(bufferlist&& data, uint64_t offset) override;
  // 条件不满足时在挂名前返回，写属性和发布都成功后才按原大小与计费字节数更新配额。
  virtual int complete(size_t accounted_size, const std::string& etag,
                       ceph::real_time *mtime, ceph::real_time set_mtime,
		       std::map<std::string, bufferlist>& attrs,
		       const std::optional<rgw::cksum::Cksum>& cksum,
		       ceph::real_time delete_at,
		       const char *if_match, const char *if_nomatch,
		       const std::string *user_data,
		       rgw_zone_set *zones_trace, bool *canceled,
		       const req_context& rctx,
                       uint32_t flags) override;
};

// 单片写入器直接写隐藏目录中的具名文件，整对象另由上传完成操作发布。
class POSIXMultipartWriter : public StoreWriter {
private:
  // 保存所属驱动，构造分片文件时使用其上下文。
  POSIXDriver* driver;
  // 借用发起方信息，单片完成路径不单独写所有者。
  const ACLOwner& owner;
  // 保留传入的放置规则，分片位置由上传目录决定。
  const rgw_placement_rule *ptail_placement_rule;
  // 写入分片属性的序号，与文件名中补零的片号对应。
  uint64_t part_num;
  // 独占目录副本，为分片文件提供有效的父目录。
  std::unique_ptr<Directory> upload_dir;
  // 持有本次写入的文件，先于父目录副本析构。
  std::unique_ptr<File> part_file;

public:
  // 从已加载的上传桶建立单片写入环境。
  POSIXMultipartWriter(const DoutPrefixProvider *dpp,
                    optional_yield y,
		    POSIXBucket* _shadow_bucket,
                    rgw_obj_key& _key,
                    POSIXDriver* _driver,
                    const ACLOwner& _owner,
                    const rgw_placement_rule *_ptail_placement_rule,
                    uint64_t _part_num) :
    StoreWriter(dpp, y),
    driver(_driver),
    owner(_owner),
    ptail_placement_rule(_ptail_placement_rule),
    part_num(_part_num),
    // 克隆目录包装以独立管理本次写入的目录描述符。
    upload_dir(_shadow_bucket->get_dir()->clone()),
    // 用不含版本的分片键创建文件包装，父指针借自上面的目录副本。
    part_file(std::make_unique<File>(get_key_fname(_key, false), upload_dir.get(), _driver->ctx()))
  // 尝试打开目录，构造函数未检查打开结果。
  { upload_dir->open(dpp); }
  virtual ~POSIXMultipartWriter() = default;

  // 按片名创建或打开文件，未请求匿名文件或截断已有内容。
  virtual int prepare(optional_yield y) override;
  // 以片内字节偏移同步写入当前文件。
  virtual int process(bufferlist&& data, uint64_t offset) override;
  // 检查 If-Match 后写片号、标签、时间及可选校验和，再传回同步或关闭错误。
  virtual int complete(size_t accounted_size, const std::string& etag,
                       ceph::real_time *mtime, ceph::real_time set_mtime,
		       std::map<std::string, bufferlist>& attrs,
		       const std::optional<rgw::cksum::Cksum>& cksum,
		       ceph::real_time delete_at,
		       const char *if_match, const char *if_nomatch,
		       const std::string *user_data,
		       rgw_zone_set *zones_trace, bool *canceled,
		       const req_context& rctx,
                       uint32_t flags) override;

};

// 分片串行化接口仅记录本实例的检查结果，不能排斥另一个请求。
class MPPOSIXSerializer : public StoreMPSerializer {
  // 借用元数据对象来检查上传及其目录是否存在。
  POSIXObject* obj;

public:
  // 只保存对象指针，没有按锁名建立共享锁。
  MPPOSIXSerializer(const DoutPrefixProvider *dpp, POSIXDriver* driver, POSIXObject* _obj, const std::string& lock_name) : obj(_obj) {}

  // 对象存在、目录类型为分片且描述符大于零才置位，否则返回 -ENOENT，未使用租期。
  virtual int try_lock(const DoutPrefixProvider *dpp, ceph::timespan dur, optional_yield y) override;
  // 只清除本实例的锁定标志，没有要释放的文件锁。
  virtual int unlock(const DoutPrefixProvider* dpp, optional_yield y) override;
};

// 生命周期串行化接口直接返回成功，不提供跨处理器互斥。
class LCPOSIXSerializer : public StoreLCSerializer {
public:
  // 不保存锁名、对象标识或持有者凭据。
  LCPOSIXSerializer(POSIXDriver* driver, const std::string& oid, const std::string& lock_name, const std::string& cookie) {}

  // 不等待租期也不申请数据库锁。
  virtual int try_lock(const DoutPrefixProvider* dpp, ceph::timespan dur, optional_yield y) override { return 0; }
  // 没有持有状态需要校验，重复释放也成功。
  virtual int unlock(const DoutPrefixProvider* dpp, optional_yield y) override { return 0; }
};

// 将生命周期任务和进度头的读写转交给本地数据库。
class POSIXLifecycle : public Lifecycle {
  // 借用驱动取得与初始化建表时相同的数据库。
  POSIXDriver* driver;

public:
  // 构造时只关联驱动，是否启动后台处理由驱动决定。
  POSIXLifecycle(POSIXDriver* _driver) : driver(_driver) {}
  virtual ~POSIXLifecycle() = default;

  // 用对象标识和标记定位一条生命周期记录。
  virtual int get_entry(const DoutPrefixProvider* dpp, optional_yield y,
                        const std::string& oid, const std::string& marker,
                        LCEntry& entry) override;
  // 将当前标记交给数据库查询下一条任务。
  virtual int get_next_entry(const DoutPrefixProvider* dpp, optional_yield y,
                             const std::string& oid, const std::string& marker,
                             LCEntry& entry) override;
  // 在指定对象标识下保存任务状态，直接返回数据库结果。
  virtual int set_entry(const DoutPrefixProvider* dpp, optional_yield y,
                        const std::string& oid, const LCEntry& entry) override;
  // 从指定标记分页读取任务，数量上限按条目计。
  virtual int list_entries(const DoutPrefixProvider* dpp, optional_yield y,
                           const std::string& oid, const std::string& marker,
                           uint32_t max_entries,
                           std::vector<LCEntry>& entries) override;
  // 删除指定任务记录，不删除桶中的对象正文。
  virtual int rm_entry(const DoutPrefixProvider* dpp, optional_yield y,
                       const std::string& oid, const LCEntry& entry) override;
  // 按对象标识读取处理进度头。
  virtual int get_head(const DoutPrefixProvider* dpp, optional_yield y,
                       const std::string& oid, LCHead& head) override;
  // 将更新后的处理进度头写回数据库。
  virtual int put_head(const DoutPrefixProvider* dpp, optional_yield y,
                       const std::string& oid, const LCHead& head) override;

  // 返回本地占位串行化器，不能据此推断已独占任务。
  virtual std::unique_ptr<LCSerializer> get_serializer(const std::string& lock_name,
                                                       const std::string& oid,
                                                       const std::string& cookie) override;
};

} } // namespace rgw::sal
