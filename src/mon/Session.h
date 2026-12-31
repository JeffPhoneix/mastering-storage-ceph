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

#ifndef CEPH_MON_SESSION_H
#define CEPH_MON_SESSION_H

#include <map>
#include <set>
#include <string>
#include <string_view>

#include "common/Clock.h" // for ceph_clock_now()
#include "common/RefCountedObj.h"
#include "include/utime.h"
#include "include/xlist.h"

#include "global/global_context.h"
#include "msg/Connection.h" // for ConnectionRef
#include "msg/msg_types.h"
#include "mon/mon_types.h"

#include "auth/AuthServiceHandler.h"
#include "osd/OSDMap.h"

#include "MonCap.h"

// 会话持有订阅对象，订阅只需反向定位接收消息的会话。
struct MonSession;

// 同一份订阅同时按会话和主题索引，续订时复用这个对象。
struct Subscription {
  // 推送时借此找到连接，移除会话前必须先清理订阅。
  MonSession *session;
  // 主题名同时是会话内查重和全局分发的键。
  std::string type;
  // 将本订阅挂到同主题链表，取消时可直接摘除。
  xlist<Subscription*>::item type_item;
  // 下次希望收到的起始版本，订阅 OSDMap 时零表示请求最新全图。
  version_t next;
  // 一次性订阅满足后删除，持续订阅由对应服务推进版本。
  bool onetime;
  // 仅一次性订阅且对端支持增量订阅时，允许发送一批增量后停下。
  bool incremental_onetime;  // has CEPH_FEATURE_INCSUBOSDMAP
  
  // 先绑定所属会话和链表节点，登记时再写入请求的版本与标志。
  Subscription(MonSession *s, const std::string& t) : session(s), type(t), type_item(this),
						 next(0), onetime(false), incremental_onetime(false) {}
};

// 连接、会话表和在途请求可以分别持有引用，摘表后对象仍可能存活。
struct MonSession : public RefCountedObject {
  // 回包和保活检查使用的连接，移除时由 Monitor 先解除连接对会话的引用。
  ConnectionRef con;
  // 记录识别时的对端类型，用于按实体类别增减特性计数。
  int con_type = 0;
  // 只从有信使的连接采集协商位，零值不纳入特性统计。
  uint64_t con_features = 0;  // zero if AnonConnection
  // 消息层实体名用于定位 OSD 编号，认证主体另存于 entity_name。
  entity_name_t name;
  // 保存识别时传入的地址集合，转发时可来自原始请求。
  entity_addrvec_t addrs;
  // 网络授权使用连接提供的对端套接字地址，转发时由匿名连接携带。
  entity_addr_t socket_addr;
  // 绝对过期时刻，消息分发会续期，清理前还会按最后保活时间复核。
  utime_t session_timeout;
  // 会话表完成摘除后置位，供仍持引用的路径识别关闭状态。
  bool closed = false;
  // 会话表通过内嵌节点判断是否已登记。
  xlist<MonSession*>::item item;
  // 转发端记录待回包的事务号，收到路由回复或关闭会话时清理。
  std::set<uint64_t> routed_request_tids;
  // 保存认证所得或转发携带的监视器授权，逐项请求仍需检查。
  MonCap caps;
  // 缓存跨站点集群的连接校验结果，后续检查可复用成功结论。
  bool validated_stretch_connection = false;

  // 握手完成与会话入表分开记录，转发会话直接沿用原请求的认证结果。
  bool authenticated = false;  ///< true if auth handshake is complete

  // 每个主题至多一条订阅，值与全局主题链表中的对象相同。
  std::map<std::string, Subscription*> sub_map;
  // 记录已发送的图版本，客户端主动回溯到更早版本时可重置为零。
  epoch_t osd_epoch = 0;       ///< the osdmap epoch sent to the mon client

  // 保存跨轮认证状态，未安装处理器时为空，最终由会话释放。
  AuthServiceHandler *auth_handler = nullptr;
  // 授权展开私有键前缀时使用认证主体的完整名称。
  EntityName entity_name;
  // 保存认证处理器返回的全局编号，初值零表示尚未填入。
  uint64_t global_id = 0;
  // 另记编号是新分配还是重新认领，部分认证方式始终保留 NONE。
  global_id_status_t global_id_status = global_id_status_t::NONE;

  // 处理转发请求时通过此连接把结果送回发起转发的监视器。
  ConnectionRef proxy_con;
  // 路由回复带回原事务号，让转发端找到等待中的请求。
  uint64_t proxy_tid = 0;

  // 订阅消息带来的主机名参与为对端选择配置。
  std::string remote_host;                ///< remote host name
  // 缓存上次下发的配置键值，供后续推送比较。
  std::map<std::string,std::string,std::less<>> last_config;    ///< most recently shared config
  // 区分从未发送与已经发送空配置，避免首次空结果被省略。
  bool any_config = false;

  // 构造时只持有连接并初始化节点，认证首轮可以先创建未入表的会话。
  MonSession(Connection *c)
    : RefCountedObject(g_ceph_context),
      con(c),
      item(this) { }

  // 在登记前采集对端信息，转发路径也可单独初始化匿名会话。
  void _ident(const entity_name_t& n, const entity_addrvec_t& av) {
    // 类型取自连接，名称和地址集合由当前接收路径提供。
    con_type = con->get_peer_type();
    name = n;
    addrs = av;
    // 独立保留套接字地址，供带网段限制的授权比对。
    socket_addr = con->get_peer_socket_addr();
    // 匿名连接没有信使，跳过协商特性的采集。
    if (con->get_messenger()) {
      // only fill in features if this is a non-anonymous connection
      con_features = con->get_features();
    }
  }

  // 最后一个引用释放时检查索引已清理，再销毁认证处理器。
  ~MonSession() override {
    //generic_dout(0) << "~MonSession " << this << dendl;
    // we should have been removed before we get destructed; see MonSessionMap::remove_session()
    // 尚在总表中的节点不能随对象一起失效。
    ceph_assert(!item.is_on_list());
    // 订阅反向指向当前会话，析构时不应再有存量。
    ceph_assert(sub_map.empty());
    // 释放握手期间移交给会话的处理器，空指针也可删除。
    delete auth_handler;
  }

  // 服务级检查没有命令名和参数，具体命令由 Monitor 另行传入完整上下文。
  bool is_capable(std::string service, int mask) {
    std::map<std::string,std::string> args;
    // 用认证主体展开角色，把调用方所需的各权限位拆成独立条件。
    return caps.is_capable(
      g_ceph_context,
      entity_name,
      service, "", args,
      mask & MON_CAP_R, mask & MON_CAP_W, mask & MON_CAP_X,
      // 以当前会话保存的对端地址判断网段是否匹配。
      get_peer_socket_addr());
  }

  // 返回供 FSMap 过滤的名称列表，空列表表示不按名称裁剪。
  std::vector<std::string> get_allowed_fs_names() const {
    return caps.allowed_fs_names();
  }

  // 检查指定文件系统是否命中请求掩码中的任一位。
  bool fs_name_capable(std::string_view fsname, __u8 mask) {
    return caps.fs_name_capable(entity_name, fsname, mask);
  }

  // 返回会话内的地址引用，使用期间需要保持会话存活。
  const entity_addr_t& get_peer_socket_addr() {
    return socket_addr;
  }

  void dump(ceph::Formatter *f) const {
    f->dump_stream("name") << name;
    f->dump_stream("entity_name") << entity_name;
    f->dump_object("addrs", addrs);
    f->dump_object("socket_addr", socket_addr);
    f->dump_string("con_type", ceph_entity_type_name(con_type));
    f->dump_unsigned("con_features", con_features);
    f->dump_stream("con_features_hex") << std::hex << con_features << std::dec;
    f->dump_string("con_features_release",
		   ceph_release_name(ceph_release_from_features(con_features)));
    f->dump_bool("open", !closed);
    f->dump_object("caps", caps);
    f->dump_bool("authenticated", authenticated);
    f->dump_unsigned("global_id", global_id);
    f->dump_stream("global_id_status") << global_id_status;
    f->dump_unsigned("osd_epoch", osd_epoch);
    f->dump_string("remote_host", remote_host);
  }
};


// 集中维护会话和订阅索引，登记与超时清理由 Monitor 在外层持有 session_map_lock。
struct MonSessionMap {
  // 总表用于遍历过期会话，每个登记项持有一份会话引用。
  xlist<MonSession*> sessions;
  // 按主题汇集不同会话的订阅，空链表可继续用于后续登记。
  std::map<std::string, xlist<Subscription*>* > subs;
  // 同一 OSD 编号可对应多个连接，删除时还需核对会话指针。
  std::multimap<int, MonSession*> by_osd;
  // 按对端类型和特性组合统计登记情况。
  FeatureMap feature_map; // type -> features -> count

  // 初始没有会话或主题，首次订阅时再分配链表。
  MonSessionMap() {}
  // 表销毁时只回收各主题的空链表，订阅应已随会话移除。
  ~MonSessionMap() {
    // 逐个回收仍保留的主题容器。
    while (!subs.empty()) {
      // 非空说明仍有订阅挂在即将释放的容器上。
      ceph_assert(subs.begin()->second->empty());
      // 先释放堆上的链表，再移除保存其指针的键。
      delete subs.begin()->second;
      subs.erase(subs.begin());
    }
  }

  // 返回当前登记数量，不计尚未入表的认证会话。
  unsigned get_size() const {
    return sessions.size();
  }

  // 调用方已清理转发请求和连接私有引用，这里撤销表内登记。
  void remove_session(MonSession *s) {
    // 重复移除会多释放一次表持有的引用。
    ceph_assert(!s->closed);
    // 遍历会话所有主题，循环内保留映射节点以便迭代器前进。
    for (std::map<std::string,Subscription*>::iterator p = s->sub_map.begin(); p != s->sub_map.end(); ++p) {
      // 先从分发链表摘下内嵌节点，再释放订阅对象。
      p->second->type_item.remove_myself();
      delete p->second;
    }
    // 统一清空已失效的订阅指针，再从会话总表摘除。
    s->sub_map.clear();
    s->item.remove_myself();
    // 只有登记时具备非负编号的 OSD 才进入辅助索引。
    if (s->name.is_osd() &&
	s->name.num() >= 0) {
      // 从同编号的首项起查找，依赖登记时已插入对应会话。
      for (auto p = by_osd.find(s->name.num());
	   p->first == s->name.num();
	   ++p)
	// 只删除当前连接对应的项，保留同编号的其他会话。
	if (p->second == s) {
	  by_osd.erase(p);
	  break;
	}
    }
    // 对称撤销登记时计入的非零特性组合。
    if (s->con_features) {
      feature_map.rm(s->con_type, s->con_features);
    }
    // 先标记关闭再放掉表引用，最后一次释放可能立即触发析构。
    s->closed = true;
    s->put();
  }

  // 创建并登记会话，初始引用留给调用方，表另取一份。
  MonSession *new_session(const entity_name_t& n,
			  const entity_addrvec_t& av,
			  Connection *c) {
    // 此时尚未根据连接填写索引依赖的字段。
    MonSession *s = new MonSession(c);
    ceph_assert(s);
    // 先确定类型、编号和特性，再据此建立索引。
    s->_ident(n, av);
    // 完成登记后返回同一个会话指针。
    add_session(s);
    return s;
  }

  // 将新建或握手期间已创建的会话纳入统一的超时管理。
  void add_session(MonSession *s) {
    // 用当前时刻加配置的超时秒数得到首次截止时刻。
    s->session_timeout = ceph_clock_now();
    s->session_timeout += g_conf()->mon_session_timeout;

    // 挂入总表并取得与 remove_session 中 put 配对的引用。
    sessions.push_back(&s->item);
    s->get();
    // 未知编号的对端暂不作为分发 OSDMap 的候选。
    if (s->name.is_osd() &&
	s->name.num() >= 0) {
      // 保留同一编号的多条连接，避免覆盖先前会话。
      by_osd.insert(std::pair<int,MonSession*>(s->name.num(), s));
    }
    // 跳过没有记录协商特性的会话。
    if (s->con_features) {
      feature_map.add(s->con_type, s->con_features);
    }
  }

  // 给图更新选取一个接收方，返回借用指针，找不到候选时返回空。
  MonSession *get_random_osd_session(OSDMap *osdmap) {
    // ok, this isn't actually random, but close enough.
    // 索引为空时无法取得最大编号。
    if (by_osd.empty())
      return 0;
    // 在零到最大编号之间抽取起点，编号空洞会影响选中概率。
    int n = by_osd.rbegin()->first + 1;
    int r = rand() % n;

    // 从不小于起点的首项开始，越过末尾时退至最后一项。
    auto p = by_osd.lower_bound(r);
    if (p == by_osd.end())
      --p;

    // 调用方未提供图时直接采用起点，不核对在线状态。
    if (!osdmap) {
      return p->second;
    }

    // 两个方向都没有命中时保留空结果。
    MonSession *s = NULL;

    // 两个游标从同一项出发，每轮优先看向小编号移动的游标。
    auto b = p;
    auto f = p;
    bool backward = true, forward = true;
    // 只要任一方向还未耗尽，就继续查找。
    while (backward || forward) {
      // 反向候选须在线且图中地址集合与连接一致。
      if (backward) {
        if (osdmap->is_up(b->first) &&
	    osdmap->get_addrs(b->first) == b->second->con->get_peer_addrs()) {
          s = b->second;
          break;
        }
        // 检查过首项后停止反向遍历，避免越过索引起点。
        if (b != by_osd.begin())
          --b;
        else
          backward = false;
      }

      // 正向游标抵达尾后位置时停止，不能再读取编号。
      forward = (f != by_osd.end());
      if (forward) {
        // 正向只检查在线状态，起点也会在此再次参与判断。
        if (osdmap->is_up(f->first)) {
          s = f->second;
          break;
        }
        // 当前项不在线才向更大的编号推进。
        ++f;
      }
    }

    // 返回首个满足对应方向条件的会话。
    return s;
  }

  // 登记或覆盖同一会话的主题订阅，分发由调用方随后触发。
  void add_update_sub(MonSession *s, const std::string& what, version_t start, bool onetime, bool incremental_onetime) {
    Subscription *sub = 0;
    // 续订直接复用两个索引已共同指向的对象。
    if (s->sub_map.count(what)) {
      sub = s->sub_map[what];
    } else {
      // 首次登记先记入会话，关闭时才能按会话找全订阅。
      sub = new Subscription(s, what);
      s->sub_map[what] = sub;

      // 全局主题链表按需创建，同主题的其他会话共享该容器。
      if (!subs.count(what))
	subs[what] = new xlist<Subscription*>;
      // 只有新订阅需要挂链，续订不会重复推送同一节点。
      subs[what]->push_back(&sub->type_item);
    }
    // 直接采用本次请求的起点，允许客户端回到更早的版本。
    sub->next = start;
    sub->onetime = onetime;
    // 持续订阅即使支持该特性，也不启用一次性增量发送。
    sub->incremental_onetime = onetime && incremental_onetime;
  }

  // 单独取消一个主题时，先撤销两个索引再释放对象。
  void remove_sub(Subscription *sub) {
    // 从所属会话删除键，使下次订阅可重新创建。
    sub->session->sub_map.erase(sub->type);
    // 摘掉分发节点后即可删除，遍历方须提前保存下一项。
    sub->type_item.remove_myself();
    delete sub;
  }
};

inline std::ostream& operator<<(std::ostream& out, const MonSession& s)
{
  out << "MonSession(" << s.name << " " << s.addrs
      << " is " << (s.closed ? "closed" : "open")
      << " " << s.caps
      << ", features 0x" << std::hex << s.con_features << std::dec
      <<  " (" << ceph_release_name(ceph_release_from_features(s.con_features))
      << "))";
  return out;
}

#endif
