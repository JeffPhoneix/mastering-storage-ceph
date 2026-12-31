// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef CEPH_AUTHMONITOR_H
#define CEPH_AUTHMONITOR_H

#include <map>
#include <set>

#include "auth/cephx/CephxKeyServer.h"
#include "global/global_init.h"
#include "include/ceph_features.h"
#include "include/types.h"
#include "mon/PaxosService.h"
#include "mon/MonitorDBStore.h"

// 旧版认证交换使用的请求消息，身份和候选方法在首包载荷中传递。
class MAuth;
// 密钥环用于初始导入以及命令返回的实体集合。
class KeyRing;
// 监视器提供本地密钥服务器、连接会话和共识分派入口。
class Monitor;

// 首版认证库采用的编号上限起点，后续扩容后才分配新编号。
#define MIN_GLOBAL_ID 0x1000

// 通过 Paxos 复制认证记录和全局编号上限，各监视器在本地推进认证交换。
class AuthMonitor : public PaxosService {

public:
  // 文件系统授权合并需区分无变化、需要写入和解析失败三种结果。
  typedef enum {
    CAPS_UPDATE_NOT_REQD, CAPS_UPDATE_REQD, CAPS_PARSING_ERR
  } caps_update;

  // 增量类型决定后续载荷按编号边界还是密钥操作解读。
  enum IncType {
    // 只携带新的全局编号上限。
    GLOBAL_ID,
    // 携带认证方法编号及密钥服务器的操作载荷。
    AUTH_DATA,
  };
  // 同一认证版本内可按顺序混排编号和密钥增量。
  struct Incremental {
    // 编解码与回放都依据此标记选择有效字段。
    IncType inc_type;
    // 编号增量中的绝对排他上限，不是本次增加的数量。
    uint64_t max_global_id;
    // 认证增量记录使用的方法编号，当前封装路径填入 CephX。
    uint32_t auth_type;
    // 已编码的密钥服务器增量，包含实体变更或整组轮换密钥。
    ceph::buffer::list auth_data;

    // 默认构造零上限记录，写入认证数据前必须切换类型。
    Incremental() : inc_type(GLOBAL_ID), max_global_id(0), auth_type(0) {}

    // 将一条增量封装为带版本和长度的记录，特性参数在此实现中未参与选择。
    void encode(ceph::buffer::list& bl, uint64_t features=-1) const {
      using ceph::encode;
      ENCODE_START(2, 2, bl);
      // 类型以固定宽度写入，避免依赖枚举的内存宽度。
      __u32 _type = (__u32)inc_type;
      encode(_type, bl);
      // 编号记录只写上限，认证记录依次写方法号和载荷。
      if (_type == GLOBAL_ID) {
	encode(max_global_id, bl);
      } else {
	encode(auth_type, bl);
	encode(auth_data, bl);
      }
      ENCODE_FINISH(bl);
    }
    // 按兼容格式恢复一条记录并推进批次中的读取位置。
    void decode(ceph::buffer::list::const_iterator& bl) {
      DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
      __u32 _type;
      // 先取类型字段，后面的两种载荷布局不能互换。
      decode(_type, bl);
      inc_type = (IncType)_type;
      // 未知类型不允许继续按认证载荷解码。
      ceph_assert(inc_type >= GLOBAL_ID && inc_type <= AUTH_DATA);
      // 只恢复该类型对应的有效字段。
      if (_type == GLOBAL_ID) {
	decode(max_global_id, bl);
      } else {
	decode(auth_type, bl);
	decode(auth_data, bl);
      }
      DECODE_FINISH(bl);
    }
    void dump(ceph::Formatter *f) const {
      f->dump_int("type", inc_type);
      f->dump_int("max_global_id", max_global_id);
      f->dump_int("auth_type", auth_type);
      f->dump_int("auth_data_len", auth_data.length());
    }
    static std::list<Incremental> generate_test_instances() {
      std::list<Incremental> ls;
      ls.emplace_back();
      ls.emplace_back();
      ls.back().inc_type = GLOBAL_ID;
      ls.back().max_global_id = 1234;
      ls.emplace_back();
      ls.back().inc_type = AUTH_DATA;
      ls.back().auth_type = 12;
      ls.back().auth_data.append("foo");
      return ls;
    }
  };

  // 在 OSD 操作的校验与写入阶段之间传递已核对的身份。
  struct auth_entity_t {
    // 守护进程身份由编号确定，解锁客户端身份由 UUID 确定。
    EntityName name;
    // 待写入的密钥和按服务区分的权限，用于幂等比对。
    EntityAuth auth;
  };


private:
  // 本轮按顺序待编码的增量，可能包含同一实体的多次覆盖。
  std::vector<Incremental> pending_auth;
  // 本地已知的共享编号上限，达到此值时取号失败。
  uint64_t max_global_id = 0;
  // 本进程的分配游标，零表示尚未从回放状态建立起点。
  uint64_t last_allocated_id = 0;
  // 持有上下文引用，供服务读取认证配置。
  boost::intrusive_ptr<CephContext> cct;

  // these are protected by mon->auth_lock
  // 成员数决定取号步长，本机序号决定偏移，成员数为零时暂停分配。
  int mon_num = 0, mon_rank = 0;

  // 迁移旧监视器权限，返回是否排入了替换记录。
  bool _upgrade_format_to_dumpling();
  // 为旧实体准备管理服务授权和缺失的引导身份。
  bool _upgrade_format_to_luminous();
  // 补齐默认身份，仅有新增时返回真。
  bool _upgrade_format_to_mimic();
  // 按共同支持的格式选择迁移步骤，存在变更时请求提案。
  void upgrade_format() override;

  // 从已应用的密钥库导出实体集合。
  void export_keyring(KeyRing& keyring);
  // 逐项排队导入，缺少权限时返回错误且不撤销此前已排队项。
  int import_keyring(KeyRing& keyring);

  // 将密钥服务器操作包装成认证服务增量，调用方仍负责安排提案。
  void push_cephx_inc(KeyServerData::Incremental& auth_inc) {
    Incremental inc;
    // 切换到认证载荷分支，避免按默认编号记录编码。
    inc.inc_type = AUTH_DATA;
    // 先封装内部操作，回放时再交给密钥服务器解析。
    encode(auth_inc, inc.auth_data);
    // 外层方法号标明这份载荷来自 CephX。
    inc.auth_type = CEPH_AUTH_CEPHX;
    // 按调用顺序保存副本，后续可复用调用方的临时对象。
    pending_auth.push_back(inc);
  }

  // 用指定服务的权限解析器检查文本并输出失败原因。
  template<typename CAP_ENTITY_CLASS>
  bool _was_parsing_fine(const std::string& entity, const std::string& caps,
    std::ostream* out);
  /* validate mon/osd/mgr/mds caps; fail on unrecognized service/type */
  // 监视器权限始终检查，其他服务是否严格检查取决于配置。
  bool valid_caps(const std::string& entity, const std::string& caps,
		  std::ostream *out);
  // 先从存储格式提取权限文本，损坏时需要可写的错误输出流。
  bool valid_caps(const std::string& type, const ceph::buffer::list& bl, std::ostream *out) {
    auto p = bl.begin();
    std::string v;
    try {
      using ceph::decode;
      // 编码有效只表明能还原字符串，仍需按服务核对语法。
      decode(v, p);
    // 编码异常转成校验失败，不再调用文本解析器。
    } catch (ceph::buffer::error& e) {
      *out << "corrupt capability encoding";
      return false;
    }
    // 沿用文本入口的服务选择和配置约束。
    return valid_caps(type, v, out);
  }
  // 按服务检查整张权限表，遇到首个错误即返回假。
  bool valid_caps(const std::map<std::string, std::string>& caps,
		  std::ostream *out);

  // 服务活跃后由主节点检查是否需要轮换或扩号。
  void on_active() override;
  // 普通写路径按待提交队列是否非空决定提案，不改动延迟参数。
  bool should_propose(double& delay) override;
  // 读取建库时预存的密钥环，缺失时保留传入对象。
  void get_initial_keyring(KeyRing *keyring);
  // 只补齐默认身份，不覆盖建库时已提供的同名密钥。
  void create_initial_keys(KeyRing *keyring);
  // 首次提案前准备轮换集、初始实体和编号边界。
  void create_initial() override;
  // 将快照和后续增量回放到本地，本实现不修改引导请求标志。
  void update_from_paxos(bool *need_bootstrap) override;
  // 为下一版清空旧的待提交队列。
  void create_pending() override;  // prepare a new pending
  // 接收其他监视器的扩号请求，按主节点当前上限准备更新。
  bool prepare_global_id(MonOpRequestRef op);
  // 持有认证锁时按预分配批量检查剩余编号。
  bool _should_increase_max_global_id(); ///< called under mon->auth_lock
  // 仅供主节点登记下一批编号的绝对边界。
  void increase_max_global_id();
  // 在锁内取号，参数为真时允许主节点按余量追加扩号请求。
  uint64_t assign_global_id(bool should_increase_max);
public:
  // 消息层持认证锁调用，返回零表示本次没有可用编号。
  uint64_t _assign_global_id(); ///< called under mon->auth_lock
  // 持认证锁发布成员数和本机序号，供后续分配共用。
  void _set_mon_num_rank(int num, int rank); ///< called under mon->auth_lock

private:
  // 在主节点核对来自其他监视器的候选密钥报告。
  bool prepare_used_pending_keys(MonOpRequestRef op);

  // 比较预计健康状态与已发布状态，供定时路径决定是否提案。
  bool check_health();

  // propose pending update to peers
  // 把下一版增量和版本标记写入同一事务。
  void encode_pending(MonitorDBStore::TransactionRef t) override;
  // 将已应用的密钥库和编号边界完整保存到事务中。
  void encode_full(MonitorDBStore::TransactionRef t) override;
  // 返回允许裁剪到的版本，零表示本次不请求裁剪。
  version_t get_trim_to() const override;

  // 返回真表示本机已接管，包括已挂起等待重试的请求。
  bool preprocess_query(MonOpRequestRef op) override;  // true if processed.
  // 可写阶段准备更新，返回真时框架继续判断是否需要提案。
  bool prepare_update(MonOpRequestRef op) override;

  // 推进旧版认证消息，布尔参数表示本轮是否可准备编号扩容。
  bool prep_auth(MonOpRequestRef op, bool paxos_writable);

  // 本地处理读取命令，需要写阶段判断时返回假。
  bool preprocess_command(MonOpRequestRef op);

  // 返回可创建的密钥类型，失败时返回负错误码并写入原因。
  int get_cipher_type(const cmdmap_t& cmdmap, std::ostream& ss) const;
  // 处理主节点命令，变更的成功回复通常由提交回调发送。
  bool prepare_command(MonOpRequestRef op);

  // 输出临时密钥环，可选权限表只在结构化输出时补入。
  void _encode_keyring(KeyRing& kr, const EntityName& entity,
    bufferlist& rdata, Formatter* fmtr,
    std::map<std::string, bufferlist>* wanted_caps=nullptr);
  // 默认用完整记录构造回复，也可指定只取主密钥和候选密钥。
  void _encode_auth(const EntityName& entity, const EntityAuth& eauth,
    bufferlist& rdata, Formatter* fmtr, bool pending_key=false,
    std::map<std::string, bufferlist>* caps=nullptr);
  // 用主密钥构造单实体回复，按需附带候选值和结构化权限。
  void _encode_key(const EntityName& entity, const EntityAuth& eauth,
    bufferlist& rdata, Formatter* fmtr, bool pending_key=false,
    std::map<std::string, bufferlist>* caps=nullptr);

  // 校验全部服务权限后才逐项填充编码表。
  int _check_and_encode_caps(const std::map<std::string, std::string>& caps,
    std::map<std::string, bufferlist>& encoded_caps, std::stringstream& ss);

  // 由末尾开关选择新建或更新，成功路径登记回调时需要有效的结果缓冲区。
  int _update_or_create_entity(const EntityName& entity, int key_type,
    const std::map<std::string, std::string>& caps, MonOpRequestRef op,
    std::stringstream& ss, std::stringstream& ds, bufferlist* rdata=nullptr,
    Formatter* fmtr=nullptr, bool create_entity=false);
  // 只创建缺失身份并生成主密钥，同名记录已存在时返回错误。
  int _create_entity(const EntityName& entity, int key_type,
    const std::map<std::string, std::string>& caps, MonOpRequestRef op,
    std::stringstream& ss, std::stringstream& ds, bufferlist* rdata,
    Formatter* fmtr);
  // 替换已有身份的权限表，沿用原密钥。
  int _update_caps(const EntityName& entity, int key_type,
    const std::map<std::string, std::string>& caps, MonOpRequestRef op,
    std::stringstream& ss, std::stringstream& ds, bufferlist* rdata,
    Formatter* fmtr);

  // 把文件系统授权与已有同类规则合并，原地改写目标权限表。
  caps_update _gen_wanted_caps(EntityAuth& e_auth,
    std::map<std::string, std::string>& newcaps, std::ostream& out);
  // 分别解析新旧规则，由具体服务决定合并是否产生变化。
  template<typename CAP_ENTITY_CLASS>
  caps_update _merge_caps(const std::string& cap_entity,
    const std::string& new_cap_str, const std::string& cur_cap_str,
    std::map<std::string, std::string>& newcaps, std::ostream& out);

  // 检查服务轮换集，返回真表示已追加轮换增量。
  bool check_rotate();
  // 仅为当前候选值仍与使用报告匹配的实体准备转正。
  void process_used_pending_keys(const std::map<EntityName,CryptoKey>& keys);

  // 当前队列存在同名写入时返回真，同名删除不算写入。
  bool entity_is_pending(EntityName& entity);
  // 用候选实体自带的权限检查已有记录，按开关决定是否比较主密钥。
  int exists_and_matches_entity(
      const auth_entity_t& entity,
      bool has_secret,
      std::stringstream& ss);
  // 显式提供待比对的完整权限表，区分缺失、冲突和幂等成功。
  int exists_and_matches_entity(
      const EntityName& name,
      const EntityAuth& auth,
      const std::map<std::string,ceph::buffer::list>& caps,
      bool has_secret,
      std::stringstream& ss);
  // 为存在的实体排队删除，缺失时返回负的不存在错误。
  int remove_entity(const EntityName &entity);
  // 排队写入完整实体，回放时同名记录会被替换。
  int add_entity(
      const EntityName& name,
      const EntityAuth& auth);

 public:
  // 绑定所属监视器和共识服务，并保留配置上下文引用。
  AuthMonitor(CephContext* cct, Monitor &mn, Paxos &p, const std::string& service_name)
    : PaxosService(mn, p, service_name), cct(cct)
  {}

  // 这里只声明旧认证消息接口，实际消息分派经由预处理和写阶段入口。
  void pre_auth(MAuth *m);

  // 定期汇集编号、候选密钥和服务轮换变更。
  void tick() override;  // check state, take actions

  // 在联合提案前解析待删除身份，两项均缺失时报告不存在。
  int validate_osd_destroy(
      int32_t id,
      const uuid_d& uuid,
      EntityName& cephx_entity,
      EntityName& lockbox_entity,
      std::stringstream& ss);
  // 在外层暂缓提案期间将已有身份的删除并入共享事务。
  void do_osd_destroy(
       const EntityName& cephx_entity,
       const EntityName& lockbox_entity);

  // 写入已校验且尚缺失的 OSD 身份，布尔值决定是否包含解锁客户端。
  int do_osd_new(
      const auth_entity_t& cephx_entity,
      const auth_entity_t& lockbox_entity,
      bool has_lockbox);
  // 输出待创建记录，正的 EEXIST 表示所需身份都已匹配，负值表示错误。
  int validate_osd_new(
      int32_t id,
      const uuid_d& uuid,
      const std::string& cephx_secret,
      const std::string& lockbox_secret,
      auth_entity_t& cephx_entity,
      auth_entity_t& lockbox_entity,
      std::stringstream& ss);

  void dump_info(ceph::Formatter *f);

  // 仅检查非空文本能否解码为 CephX 密钥，不判定实体权限。
  bool is_valid_cephx_key(const std::string& k) {
    // 缺失密钥不能当作格式有效的输入。
    if (k.empty())
      return false;

    EntityAuth ea;
    try {
      // 在临时记录中尝试解码，不改变已有认证库。
      ea.key.decode_base64(k);
      return true;
    } catch (ceph::buffer::error& e) { /* fallthrough */ }
    // 捕获编码异常后统一按无效密钥返回。
    return false;
  }
};


WRITE_CLASS_ENCODER_FEATURES(AuthMonitor::Incremental)

#endif
