// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Copyright (C) 2017 Red Hat Inc.
 *
 * Author: J. Eric Ivancich <ivancich@redhat.com>
 *
 * This is free software; you can redistribute it and/or modify it
 * under the terms of the GNU Lesser General Public License version
 * 2.1, as published by the Free Software Foundation.  See file
 * COPYING.
 */


#pragma once

/* COMPILATION OPTIONS
 *
 * The prop_heap does not seem to be necessary. The only thing it
 * would help with is quickly finding the minimum proportion/prioity
 * when an idle client became active. To have the code maintain the
 * proportional heap, define USE_PROP_HEAP (i.e., compiler argument
 * -DUSE_PROP_HEAP).
 */

#include <assert.h>

#include <cmath>
#include <memory>
#include <map>
#include <deque>
#include <queue>
#ifndef WITH_CRIMSON
#include <atomic>
#include <mutex>
#include <condition_variable>
#include <thread>
#endif
#include <iostream>
#include <sstream>
#include <limits>
#include <variant>

#include "indirect_intrusive_heap.h"
#include "../support/src/run_every.h"
#include "dmclock_util.h"
#include "dmclock_recs.h"

#ifdef PROFILE
#include "profile.h"
#endif


namespace crimson {

  namespace dmclock {

    namespace c = crimson;

    // 禁用保留或权重时把对应标签置于末端，优先使用正无穷。
    constexpr double max_tag = std::numeric_limits<double>::is_iec559 ?
      std::numeric_limits<double>::infinity() :
      std::numeric_limits<double>::max();
    // 未设上限时取最小标签，让上限检查立即通过。
    constexpr double min_tag = std::numeric_limits<double>::is_iec559 ?
      -std::numeric_limits<double>::infinity() :
      std::numeric_limits<double>::lowest();
    constexpr unsigned tag_modulo = 1000000;

    // 默认五分钟无相应进展后可把客户端标为空闲。
    constexpr auto standard_idle_age  = std::chrono::seconds(300);
    // 默认十分钟后才考虑移除已排空的客户端。
    constexpr auto standard_erase_age = std::chrono::seconds(600);
    // 常规清理每分钟采样一次，年龄判断精度受采样间隔影响。
    constexpr auto standard_check_time = std::chrono::seconds(60);
    // 单轮删除达到配额后缩短到五秒再查。
    constexpr auto aggressive_check_time = std::chrono::seconds(5);
    // 每次最多移除两千条客户端记录，限制单轮持锁删除量。
    constexpr unsigned standard_erase_max = 2000;

    // 上限策略决定超前请求是等待、借用空余能力还是入队时被拒绝。
    enum class AtLimit {
      // requests are delayed until the limit is restored
      // 权重调度等到上限标签到期，保留标签另行判断。
      Wait,
      // requests are allowed to exceed their limit, if all other reservations
      // are met and below their limits
      // 常规候选都不可用时，允许提前从权重堆或保留堆取请求。
      Allow,
      // if an incoming request would exceed its limit, add_request() will
      // reject it with EAGAIN instead of adding it to the queue. cannot be used
      // with DelayedTagCalc, because add_request() needs an accurate tag
      // 入队时须能算出真实上限标签，因此拒绝模式要求立即计算。
      Reject,
    };

    // when AtLimit::Reject is used, only start rejecting requests once their
    // limit is above this threshold. requests under this threshold are
    // enqueued and processed like AtLimit::Wait
    // 拒绝阈值是相对于到达时刻允许超前的秒数。
    using RejectThreshold = Time;

    // the AtLimit constructor parameter can either accept AtLimit or a value
    // for RejectThreshold (which implies AtLimit::Reject)
    // 传入秒数隐含选择拒绝模式，直接传枚举时阈值为零。
    using AtLimitParam = std::variant<AtLimit, RejectThreshold>;

    // 调用方提供每个调度对象的服务参数，计算标签时直接乘缓存的倒数。
    struct ClientInfo {
      // 保留速率按每秒可服务的成本单位计，零关闭此通道。
      double reservation;  // minimum
      // 相对权重越大，同样成本推进的虚拟时间越少。
      double weight;       // proportional
      // 上限速率限定权重调度的放行节奏，零表示不限速。
      double limit;        // maximum

      // multiplicative inverses of above, which we use in calculations
      // and don't want to recalculate repeatedly
      // 每单位保留成本对应的秒数，也用于权重出队后的回退。
      double reservation_inv;
      // 单位成本对应的权重标签增量，零权重另用极大标签表示。
      double weight_inv;
      // 单位成本对应的限速间隔，零值交给标签计算特殊处理。
      double limit_inv;

      // order parameters -- min, "normal", max
      // 构造与后续改配共用换算逻辑，避免原值和倒数采用不同规则。
      ClientInfo(double _reservation, double _weight, double _limit) {
	update(_reservation, _weight, _limit);
      }
 
      // 修改参数时同步重算三项倒数，已经生成的请求标签不会在此重算。
      inline void update(double _reservation, double _weight, double _limit) {
       reservation = _reservation;
       weight = _weight;
       limit = _limit;
       // 各维度单独判断零值，避免除零并保留禁用标记。
       reservation_inv = (0.0 == reservation) ? 0.0 : 1.0 / reservation;
       weight_inv = (0.0 == weight) ? 0.0 : 1.0 / weight;
       limit_inv = (0.0 == limit) ? 0.0 : 1.0 / limit;
      }

      friend std::ostream& operator<<(std::ostream& out,
				      const ClientInfo& client) {
	out <<
	  "{ ClientInfo:: r:" << client.reservation <<
	  " w:" << std::fixed << client.weight <<
	  " l:" << std::fixed << client.limit <<
	  " 1/r:" << std::fixed << client.reservation_inv <<
	  " 1/w:" << std::fixed << client.weight_inv <<
	  " 1/l:" << std::fixed << client.limit_inv <<
	  " }";
	return out;
      }
    }; // class ClientInfo


    // 每个请求携带三个调度标签及其计算依据，只有队首参与跨客户端比较。
    struct RequestTag {
      // 保留标签不晚于当前时间时可直接按保留份额出队。
      double   reservation;
      // 权重标签用于在候选间排序，无需等到该数值对应的时刻。
      double   proportion;
      // 上限标签决定何时能进入常规权重竞争。
      double   limit;
      // 额外的总服务成本同时影响权重与上限。
      uint32_t delta;
      // 额外的保留成本在权重出队时也随本次成本回退。
      uint32_t rho;
      // 保存本次请求自身成本，延迟算标签时仍要使用。
      Cost     cost;
      // 上限堆扫描到已到期的队首才将此位置真。
      bool     ready; // true when within limit
      // 保留实际到达秒数，不能用后来升到队首的时刻替换。
      Time     arrival;

      // 沿同一客户端的历史标签递推，新请求尚未经上限检查。
      RequestTag(const RequestTag& prev_tag,
		 const ClientInfo& client,
		 const uint32_t _delta,
		 const uint32_t _rho,
		 const Time time,
		 const Cost _cost = 1u,
		 const double anticipation_timeout = 0.0) :
	delta(_delta),
	rho(_rho),
	cost(_cost),
	ready(false),
	arrival(time)
      {
	// 即使没有跨服务器增量，本次请求也必须消耗正成本。
	assert(cost > 0);
	Time max_time = time;
	// 与上次到达的间隔小于预期窗口时，允许时间下界向前移一个窗口。
	if (time - anticipation_timeout < prev_tag.arrival)
	  max_time -= anticipation_timeout;
	
	// 保留进度只计入保留阶段反馈及本次成本。
	reservation = tag_calc(max_time,
			       prev_tag.reservation,
			       client.reservation_inv,
			       rho,
			       true,
			       cost);
	// 权重进度计入全部反馈，零权重让该请求退出权重竞争。
	proportion = tag_calc(max_time,
			      prev_tag.proportion,
			      client.weight_inv,
			      delta,
			      true,
			      cost);
	// 上限也计入总反馈，但零速率在此维度取极小值以直接放行。
	limit = tag_calc(max_time,
			 prev_tag.limit,
			 client.limit_inv,
			 delta,
			 false,
			 cost);

	// 保留和权重至少要有一个可用，否则请求没有出队途径。
	assert(reservation < max_tag || proportion < max_tag);
      }

      // 将整组反馈拆成总量和保留量，复用相同的时间下界和成本算法。
      RequestTag(const RequestTag& prev_tag,
		 const ClientInfo& client,
		 const ReqParams req_params,
		 const Time time,
		 const Cost cost = 1u,
		 const double anticipation_timeout = 0.0) :
	RequestTag(prev_tag, client, req_params.delta, req_params.rho, time,
		   cost, anticipation_timeout)
      { /* empty */ }

      // 直接给定三项标签，用于建立历史起点或暂存尚未算标签的请求。
      RequestTag(const double _res, const double _prop, const double _lim,
		 const Time _arrival,
		 const uint32_t _delta = 0,
		 const uint32_t _rho = 0,
		 const Cost _cost = 1u) :
	reservation(_res),
	proportion(_prop),
	limit(_lim),
	delta(_delta),
	rho(_rho),
	cost(_cost),
	ready(false),
	arrival(_arrival)
      {
	// 即便是占位标签也要求成本有效且至少一条服务路径可用。
	assert(cost > 0);
	assert(reservation < max_tag || proportion < max_tag);
      }

      // 复制出队快照时保留就绪状态和成本，供移除队首后继续记账。
      RequestTag(const RequestTag& other) :
	reservation(other.reservation),
	proportion(other.proportion),
	limit(other.limit),
	delta(other.delta),
	rho(other.rho),
	cost(other.cost),
	ready(other.ready),
	arrival(other.arrival)
      { /* empty */ }

      static std::string format_tag_change(double before, double after) {
	if (before == after) {
	  return std::string("same");
	} else {
	  std::stringstream ss;
	  ss << format_tag(before) << "=>" << format_tag(after);
	  return ss.str();
	}
      }

      static std::string format_tag(double value) {
	if (max_tag == value) {
	  return std::string("max");
	} else if (min_tag == value) {
	  return std::string("min");
	} else {
	  return format_time(value, tag_modulo);
	}
      }

    private:

      // 把历史服务进度换算成当前标签，同时限制其不能早于时间下界。
      static double tag_calc(const Time time,
			     const double prev,
			     const double increment,
			     const uint32_t dist_req_val,
			     const bool extreme_is_high,
			     const Cost cost) {
	// 倒数为零时按维度选择极值，无需用上次标签递推。
	if (0.0 == increment) {
	  // 保留与权重使用极大值排到最后，上限使用极小值免于等待。
	  return extreme_is_high ? max_tag : min_tag;
	} else {
	  // insure 64-bit arithmetic before conversion to double
	  // 先把反馈扩到 64 位再加本次成本，避免两个 32 位数相加回绕。
	  double tag_increment = increment * (uint64_t(dist_req_val) + cost);
	  // 历史进度落后时从时间下界起算，仍超前时保留累计间隔。
	  return std::max(time, prev + tag_increment);
	}
      }

      friend std::ostream& operator<<(std::ostream& out,
				      const RequestTag& tag) {
	out <<
	  "{ RequestTag:: ready:" << (tag.ready ? "true" : "false") <<
	  " r:" << format_tag(tag.reservation) <<
	  " p:" << format_tag(tag.proportion) <<
	  " l:" << format_tag(tag.limit) <<
#if 0 // try to resolve this to make sure Time is operator<<'able.
	  " arrival:" << tag.arrival <<
#endif
	  " }";
	return out;
      }
    }; // class RequestTag

    // C is client identifier type, R is request type,
    // IsDelayed controls whether tag calculation is delayed until the request
    //   reaches the front of its queue. This is an optimization over the
    //   originally published dmclock algorithm, allowing it to use the most
    //   recent values of rho and delta.
    // U1 determines whether to use client information function dynamically,
    // B is heap branching factor
    // 以客户端为单位维护多个堆，每个堆都只比较各自队首，推送和拉取共用选择逻辑。
    template<typename C, typename R, bool IsDelayed, bool U1, unsigned B,
	     typename BackgroundJob=RunEvery>
    class PriorityQueueBase {
      // we don't want to include gtest.h just for FRIEND_TEST
      friend class dmclock_server_client_idle_erase_Test;
      friend class dmclock_server_add_req_pushprio_queue_Test;

      // types used for tag dispatch to select between implementations
      // 用模板布尔值在编译期选择入队和出队时的标签算法。
      using TagCalc = std::integral_constant<bool, IsDelayed>;
      // 延迟模式仅为当前队首计算有效标签。
      using DelayedTagCalc = std::true_type;
      // 立即模式让每个请求入队时就取得完整标签。
      using ImmediateTagCalc = std::false_type;

    public:

      // 请求只有一个所有者，出队时从客户端队列移给接收方。
      using RequestRef = std::unique_ptr<R>;

    protected:

      // 记录老化用单调时钟，与比较调度标签的系统时间分开。
      using Clock = std::chrono::steady_clock;
      // 采样时刻只在清理逻辑内比较。
      using TimePoint = Clock::time_point;
      // 清理配置统一换算成毫秒保存。
      using Duration = std::chrono::milliseconds;
      // 一次采样把单调时刻映射到当时的入队序号。
      using MarkPoint = std::pair<TimePoint,Counter>;

      // 比较器可忽略就绪位，也可让已就绪对象后移或前移。
      enum class ReadyOption {ignore, lowers, raises};

      // forward decl for friend decls
      // 各堆分别指定比较字段、就绪位优先级和是否叠加权重偏移。
      template<double RequestTag::*, ReadyOption, bool>
      struct ClientCompare;

      // 队列节点把请求所有权与用于调度的元数据绑定。
      class ClientReq {
	friend PriorityQueueBase;

	// 延迟模式下非队首节点只需保留到达时刻和成本供后续计算。
	RequestTag tag;
	// 记录请求归属的调度对象，多个请求可共用同一个客户端记录。
	C          client_id;
	// 节点持有请求直至正常出队、移除或销毁。
	RequestRef request;

      public:

	// 入队时复制标签与标识，移动独占指针以免复制请求本体。
	ClientReq(const RequestTag& _tag,
		  const C&          _client_id,
		  RequestRef&&      _request) :
	  tag(_tag),
	  client_id(_client_id),
	  request(std::move(_request))
	{
	  // empty
	}

	friend std::ostream& operator<<(std::ostream& out, const ClientReq& c) {
	  out << "{ ClientReq:: tag:" << c.tag << " client:" <<
	    c.client_id << " }";
	  return out;
	}
      }; // class ClientReq

      // 推送回调拿走请求后，调用方仍可用此快照修正保留进度。
      struct RequestMeta {
        // 用标识重新定位需要修正的客户端。
        C          client_id;
        // 保存刚出队的成本和保留增量，不依赖新队首。
        RequestTag tag;

        // 复制两项元数据，使其不随原节点删除而失效。
        RequestMeta(const C&  _client_id, const RequestTag& _tag) :
          client_id(_client_id),
          tag(_tag)
        {
          // empty
        }
      };

    public:

      // NOTE: ClientRec is in the "public" section for compatibility
      // with g++ 4.8.4, which complains if it's not. By g++ 6.3.1
      // ClientRec could be "protected" with no issue. [See comments
      // associated with function submit_top_request.]
      // 单个客户端共享一条先进先出队列和一套跨请求延续的调度历史。
      class ClientRec {
	friend PriorityQueueBase<C,R,IsDelayed,U1,B,BackgroundJob>;

	// 查找服务配置和回传调度结果使用同一个键。
	C                     client;
	// 保存最近一次实际计算的历史基线，队列清空时仍保留。
	RequestTag            prev_tag;
	// 同一客户端只让最早的待处理请求参与各堆排序。
	std::deque<ClientReq> requests;

	// amount added from the proportion tag as a result of
	// an idle client becoming unidle
	// 从空闲恢复时把本地权重进度对齐到活跃客户端的最小进度。
	double                prop_delta = 0.0;

	// 每个堆独立维护节点位置，保留进度改变时可直接定位。
	c::IndIntruHeapData   reserv_heap_data {};
	// 上限堆用此位置下移已通过限速检查的客户端。
	c::IndIntruHeapData   lim_heap_data {};
	// 就绪堆用此位置提升刚获准按权重竞争的客户端。
	c::IndIntruHeapData   ready_heap_data {};
// 可选的纯权重堆还需独立的位置字段。
#if USE_PROP_HEAP
	c::IndIntruHeapData   prop_heap_data {};
#endif

      public:

	// 配置指针由外部提供，队列不接管其生命周期。
	const ClientInfo*     info;
	// 新建或老化后为真，下次入队要重新寻找权重基准。
	bool                  idle;
	// 最近一次更新历史标签时的全局序号，用于闲置和删除判断。
	Counter               last_tick;
	// 最近一次成功入队提供的保留增量，供后继队首使用。
	uint32_t              cur_rho;
	// 最近一次成功入队提供的总增量，同一客户端的排队请求共享它。
	uint32_t              cur_delta;

	// 新客户端从零标签和空闲状态开始，首次入队会覆盖初始反馈。
	ClientRec(C _client,
		  const ClientInfo* _info,
		  Counter current_tick) :
	  client(_client),
	  prev_tag(0.0, 0.0, 0.0, TimeZero),
	  info(_info),
	  idle(true),
	  last_tick(current_tick),
	  cur_rho(1),
	  cur_delta(1)
	{
	  // empty
	}

	// 返回历史基线，立即模式下它可能对应队尾而非队首。
	inline const RequestTag& get_req_tag() const {
	  return prev_tag;
	}

	// 只用未被禁用的标签覆盖历史，以便改配后能从原有进度继续。
	static inline void assign_unpinned_tag(double& lhs, const double rhs) {
	  // 两端极值都表示策略标记，不能参与后续的普通累加。
	  if (rhs != max_tag && rhs != min_tag) {
	    lhs = rhs;
	  }
	}

	// 保存三条有效进度及到达时间，并刷新清理所用的序号。
	inline void update_req_tag(const RequestTag& _prev,
				   const Counter& _tick) {
	  // 各维度独立更新，某一项被禁用不妨碍其他进度前移。
	  assign_unpinned_tag(prev_tag.reservation, _prev.reservation);
	  assign_unpinned_tag(prev_tag.limit, _prev.limit);
	  assign_unpinned_tag(prev_tag.proportion, _prev.proportion);
	  // 预期窗口比较实际到达时间，即使某项标签被跳过也要更新。
	  prev_tag.arrival = _prev.arrival;
	  // 此处记录的是算标签时的全局序号，并非出队次数。
	  last_tick = _tick;
	}

	// 追加到队尾时转移所有权，跨客户端的堆调整由外层完成。
	inline void add_request(const RequestTag& tag, RequestRef&& request) {
	  requests.emplace_back(tag, client, std::move(request));
	}

	// 只读比较器在确认非空后借用队首。
	inline const ClientReq& next_request() const {
	  return requests.front();
	}

	// 调度器通过可写队首修改就绪位或移走请求。
	inline ClientReq& next_request() {
	  return requests.front();
	}

	// 正常出队先保存请求和标签，再销毁原节点。
	inline void pop_request() {
	  requests.pop_front();
	}

	// 空记录仍可留在堆中，是否有候选取决于本地队列。
	inline bool has_request() const {
	  return !requests.empty();
	}

	// 只计待取请求，已移交的在途请求不在其中。
	inline size_t request_count() const {
	  return requests.size();
	}

	// NB: because a deque is the underlying structure, this
	// operation might be expensive
	// 从最早的请求开始过滤，返回值告诉外层是否需要重新排堆。
	bool remove_by_req_filter_fw(std::function<bool(RequestRef&&)> filter_accum) {
	  bool any_removed = false;
	  // 删除会使原迭代器失效，下一位置由对应分支决定。
	  for (auto i = requests.begin();
	       i != requests.end();
	       /* no inc */) {
	    // 回调返回真才删除，返回假时必须保留节点中的所有权。
	    if (filter_accum(std::move(i->request))) {
	      any_removed = true;
	      // 从删除后返回的后继继续，避免漏查相邻命中项。
	      i = requests.erase(i);
	    } else {
	      // 保留当前请求时才显式前进。
	      ++i;
	    }
	  }
	  return any_removed;
	}

	// NB: because a deque is the underlying structure, this
	// operation might be expensive
	// 从最新请求向前过滤，允许接收方按逆序收集移除项。
	bool remove_by_req_filter_bw(std::function<bool(RequestRef&&)> filter_accum) {
	  bool any_removed = false;
	  // 逆序遍历同样不能在循环头无条件前进。
	  for (auto i = requests.rbegin();
	       i != requests.rend();
	       /* no inc */) {
	    // 回调可以移走命中项，未命中时仍须留下有效请求。
	    if (filter_accum(std::move(i->request))) {
	      any_removed = true;
	      // 反向迭代器的基址位于当前元素之后，先换到待删位置再重建反向迭代器。
	      i = decltype(i){ requests.erase(std::next(i).base()) };
	    } else {
	      // 未删除时继续检查更早的请求。
	      ++i;
	    }
	  }
	  return any_removed;
	}

	// 访问顺序只作用于单个客户端，不改变幸存请求的相对次序。
	inline bool
	remove_by_req_filter(std::function<bool(RequestRef&&)> filter_accum,
			     bool visit_backwards) {
	  // 指定逆序时先访问队尾，否则从队首开始。
	  if (visit_backwards) {
	    return remove_by_req_filter_bw(filter_accum);
	  } else {
	    return remove_by_req_filter_fw(filter_accum);
	  }
	}

	friend std::ostream&
	operator<<(std::ostream& out,
		   const typename PriorityQueueBase::ClientRec& e) {
	  out << "{ ClientRec::" <<
	    " client:" << e.client <<
	    " prev_tag:" << e.prev_tag <<
	    " req_count:" << e.requests.size() <<
	    " top_req:";
	  if (e.has_request()) {
	    out << e.next_request();
	  } else {
	    out << "none";
	  }
	  out << " }";

	  return out;
	}
      }; // class ClientRec

      // 映射和各个堆共享客户端记录，只有全部释放后记录才销毁。
      using ClientRecRef = std::shared_ptr<ClientRec>;

      // when we try to get the next request, we'll be in one of three
      // situations -- we'll have one to return, have one that can
      // fire in the future, or not have any
      // 选择结果区分可立即取出、应稍后再查和没有候选。
      enum class NextReqType { returning, future, none };

      // specifies which queue next request will get popped from
      // 上限堆只负责放行，真正出队只从保留堆或就绪堆发生。
      enum class HeapId { reservation, ready };

      // this is returned from next_req to tell the caller the situation
      // 选择阶段只返回取请求的位置或复查时刻，尚未移走请求。
      struct NextReq {
	// 类型决定联合体中哪个成员有效。
	NextReqType type;
	union {
	  // 立即可取时指出胜出的堆。
	  HeapId    heap_id;
	  // 需要等待时给出绝对秒数，醒来后仍须重新选取。
	  Time      when_ready;
	};

	// 默认无候选，此时不读取联合体。
	inline explicit NextReq() :
	  type(NextReqType::none)
	{ }

	// 指定堆意味着调用方可在同一临界区内取出堆顶请求。
	inline NextReq(HeapId _heap_id) :
	  type(NextReqType::returning),
	  heap_id(_heap_id)
	{ }

	// 指定时刻只安排复查，队首继续归队列所有。
	inline NextReq(Time _when_ready) :
	  type(NextReqType::future),
	  when_ready(_when_ready)
	{ }

	// calls to this are clearer than calls to the default
	// constructor
	// 空结果不携带请求或截止时间。
	static inline NextReq none() {
	  return NextReq();
	}
      };


      // a function that can be called to look up client information
      // 由调用方按客户端键提供配置，实际算标签时必须能解引用。
      using ClientInfoFunc = std::function<const ClientInfo*(const C&)>;


      // 判断是否还有排队请求，保留空客户端记录不影响结果。
      bool empty() const {
	// 读取堆顶和检查队首期间不能让出队或清理改变记录。
	DataGuard g(data_mtx);
	// 有请求的客户端排在空记录前，因此只需检查堆顶。
	return (resv_heap.empty() || ! resv_heap.top().has_request());
      }


      // 统计仍被索引的客户端，包含暂时没有请求的记录。
      size_t client_count() const {
	// 与后台移除互斥，取同一时刻的堆大小。
	DataGuard g(data_mtx);
	return resv_heap.size();
      }


      // 汇总所有客户端本地队列长度，每个客户端只在保留堆中统计一次。
      size_t request_count() const {
	// 整次遍历持锁，防止插入或删除改变堆位置。
	DataGuard g(data_mtx);
	size_t total = 0;
	// 从每个记录取请求数，空记录贡献零。
	for (auto i = resv_heap.cbegin(); i != resv_heap.cend(); ++i) {
	  total += i->request_count();
	}
	return total;
      }


      // 对所有客户端执行过滤，只重排发生删除的记录。
      bool remove_by_req_filter(std::function<bool(RequestRef&&)> filter_accum,
				bool visit_backwards = false) {
	bool any_removed = false;
	// 回调在队列保护范围内执行，使用互斥锁时不得重入同一队列。
	DataGuard g(data_mtx);
	// 按映射顺序遍历客户端，逆序选项只传给各自的本地队列。
	for (auto i : client_map) {
	  bool modified =
	    i.second->remove_by_req_filter(filter_accum, visit_backwards);
	  // 删除可能换掉队首或清空队列，各堆都要按新状态重新定位。
	  if (modified) {
	    resv_heap.adjust(*i.second);
	    limit_heap.adjust(*i.second);
	    ready_heap.adjust(*i.second);
#if USE_PROP_HEAP
	    prop_heap.adjust(*i.second);
#endif
	    // 任何客户端发生删除就保留成功标记，仍继续扫描其余客户端。
	    any_removed = true;
	  }
	}
	return any_removed;
      }


      // use as a default value when no accumulator is provide
      // 默认接收器不移走指针，后续清空节点时释放请求。
      static void request_sink(RequestRef&& req) {
	// do nothing
      }


      // 排空指定客户端并按所选顺序交给回调，保留客户端的调度历史。
      void remove_by_client(const C& client,
			    bool reverse = false,
			    std::function<void (RequestRef&&)> accum = request_sink) {
	// 查表、回调和清空在同一临界区，避免并发入队被误删。
	DataGuard g(data_mtx);

	auto i = client_map.find(client);

	// 未建档或已经老化删除时无需通知回调。
	if (i == client_map.end()) return;

	// 逆序收集时先交给回调最新入队的请求。
	if (reverse) {
	  for (auto j = i->second->requests.rbegin();
	       j != i->second->requests.rend();
	       ++j) {
	    // 回调可接管独占指针，节点在遍历结束后统一清除。
	    accum(std::move(j->request));
	  }
	} else {
	  // 默认按入队顺序逐项交付。
	  for (auto j = i->second->requests.begin();
	       j != i->second->requests.end();
	       ++j) {
	    // 将当前请求交给收集方，未被取走的对象仍由队列持有。
	    accum(std::move(j->request));
	  }
	}

	// 删除全部节点并释放未转移的请求，不从映射删除客户端。
	i->second->requests.clear();

	// 空记录须在各堆中后移，以免挡住其他客户端。
	resv_heap.adjust(*i->second);
	limit_heap.adjust(*i->second);
	ready_heap.adjust(*i->second);
#if USE_PROP_HEAP
	prop_heap.adjust(*i->second);
#endif
      }


      // 返回模板指定的堆分支数，各调度堆使用相同的扇出。
      unsigned get_heap_branching_factor() const {
	return B;
      }


      // 只刷新已建档客户端的配置指针，现存标签保持原值。
      void update_client_info(const C& client_id) {
	// 保护查表和指针替换，避免与计算队首标签交错。
	DataGuard g(data_mtx);
	auto client_it = client_map.find(client_id);
	// 未知客户端留到首次入队再创建。
	if (client_map.end() != client_it) {
	  ClientRec& client = (*client_it->second);
	  // 重新调用外部配置查询，后续计算使用新指针。
	  client.info = client_info_f(client_id);
	}
      }


      // 批量刷新所有已登记对象，包括仍处于空闲期的记录。
      void update_client_infos() {
	// 持锁遍历使清理任务不能在刷新过程中移除记录。
	DataGuard g(data_mtx);
	// 逐个按原客户端键查询配置，不改变请求顺序。
	for (auto i : client_map) {
	  i.second->info = client_info_f(i.second->client);
	}
      }


      friend std::ostream& operator<<(std::ostream& out,
				      const PriorityQueueBase& q) {
	std::lock_guard<decltype(q.data_mtx)> guard(q.data_mtx);

	out << "{ PriorityQueue::";
	for (const auto& c : q.client_map) {
	  out << "  { client:" << c.first << ", record:" << *c.second <<
	    " }";
	}
	if (!q.resv_heap.empty()) {
	  const auto& resv = q.resv_heap.top();
	  out << " { reservation_top:" << resv << " }";
	  const auto& ready = q.ready_heap.top();
	  out << " { ready_top:" << ready << " }";
	  const auto& limit = q.limit_heap.top();
	  out << " { limit_top:" << limit << " }";
	} else {
	  out << " HEAPS-EMPTY";
	}
	out << " }";

	return out;
      }

      // for debugging
      void display_queues(std::ostream& out,
			  bool show_res = true,
			  bool show_lim = true,
			  bool show_ready = true,
			  bool show_prop = true) const {
	auto filter = [](const ClientRec& e)->bool { return true; };
	DataGuard g(data_mtx);
	if (show_res) {
	  resv_heap.display_sorted(out << "RESER:", filter);
	}
	if (show_lim) {
	  limit_heap.display_sorted(out << "LIMIT:", filter);
	}
	if (show_ready) {
	  ready_heap.display_sorted(out << "READY:", filter);
	}
#if USE_PROP_HEAP
	if (show_prop) {
	  prop_heap.display_sorted(out << "PROPO:", filter);
	}
#endif
      } // display_queues


    protected:

      // The ClientCompare functor is essentially doing a precedes?
      // operator, returning true if and only if the first parameter
      // must precede the second parameter. If the second must precede
      // the first, or if they are equivalent, false should be
      // returned. The reason for this behavior is that it will be
      // called to test if two items are out of order and if true is
      // returned it will reverse the items. Therefore false is the
      // default return when it doesn't matter to prevent unnecessary
      // re-ordering.
      //
      // The template is supporting variations in sorting based on the
      // heap in question and allowing these variations to be handled
      // at compile-time.
      //
      // tag_field determines which tag is being used for comparison
      //
      // ready_opt determines how the ready flag influences the sort
      //
      // use_prop_delta determines whether the proportional delta is
      // added in for comparison
      // 各堆共用严格先后关系，返回真表示左侧客户端应排在前面。
      template<double RequestTag::*tag_field,
	       ReadyOption ready_opt,
	       bool use_prop_delta>
      struct ClientCompare {
	bool operator()(const ClientRec& n1, const ClientRec& n2) const {
	  // 必须先检查本地队列，空记录没有可比较的队首标签。
	  if (n1.has_request()) {
	    // 双方都有待取请求时才进入标签比较。
	    if (n2.has_request()) {
	      const auto& t1 = n1.next_request().tag;
	      const auto& t2 = n2.next_request().tag;
	      // 忽略就绪位或双方状态相同时才比较数值，数值相等不强制换位。
	      if (ReadyOption::ignore == ready_opt || t1.ready == t2.ready) {
		// if we don't care about ready or the ready values are the same
		// 权重排序要计入从空闲恢复时确定的客户端偏移。
		if (use_prop_delta) {
		  return (t1.*tag_field + n1.prop_delta) <
		    (t2.*tag_field + n2.prop_delta);
		} else {
		  // 保留和上限直接比较标签，较早的时刻在前。
		  return t1.*tag_field < t2.*tag_field;
		}
	      // 就绪堆让已通过上限检查的一方先参与权重竞争。
	      } else if (ReadyOption::raises == ready_opt) {
		// use_ready == true && the ready fields are different
		return t1.ready;
	      } else {
		// 上限堆反向排列就绪位，尚待检查的队首排在已放行者前面。
		return t2.ready;
	      }
	    } else {
	      // n1 has request but n2 does not
	      // 只有左侧有请求时，无论标签多大都排在空记录之前。
	      return true;
	    }
	  // 左侧为空时不能抢在有请求的右侧之前。
	  } else if (n2.has_request()) {
	    // n2 has request but n1 does not
	    return false;
	  } else {
	    // both have none; keep stable w false
	    // 两个空记录等价，无需交换。
	    return false;
	  }
	}
      };

      // 按键查询调用方维护的速率配置，建档和动态刷新都使用它。
      ClientInfoFunc        client_info_f;
      // 启用动态模式后每次取计算参数都会重新查询。
      static constexpr bool is_dynamic_cli_info_f = U1;

// 普通构建用互斥锁串行化映射、堆和队列操作，Crimson 分支的守卫不实际加锁。
#ifdef WITH_CRIMSON
      static constexpr int data_mtx = 0;
      struct DataGuard { DataGuard(int) {} };
#else
      mutable std::mutex data_mtx;
      using DataGuard = std::lock_guard<decltype(data_mtx)>;
#endif

      // stable mapping between client ids and client queues
      // 同一个键只建一条记录，各堆通过共享引用观察同一队首。
      std::map<C,ClientRecRef> client_map;

      // 保留堆忽略上限就绪位，优先给出最早到期的保留请求。
      c::IndIntruHeap<ClientRecRef,
		      ClientRec,
		      &ClientRec::reserv_heap_data,
		      ClientCompare<&RequestTag::reservation,
				    ReadyOption::ignore,
				    false>,
		      B> resv_heap;
// 可选的权重堆只比较修正后的权重标签，不区分是否就绪。
#if USE_PROP_HEAP
      c::IndIntruHeap<ClientRecRef,
		      ClientRec,
		      &ClientRec::prop_heap_data,
		      ClientCompare<&RequestTag::proportion,
				    ReadyOption::ignore,
				    true>,
		      B> prop_heap;
#endif
      // 上限堆先看未就绪对象，再按最早可放行时刻排序。
      c::IndIntruHeap<ClientRecRef,
		      ClientRec,
		      &ClientRec::lim_heap_data,
		      ClientCompare<&RequestTag::limit,
				    ReadyOption::lowers,
				    false>,
		      B> limit_heap;
      // 就绪堆先看已放行对象，再比较加上客户端偏移的权重标签。
      c::IndIntruHeap<ClientRecRef,
		      ClientRec,
		      &ClientRec::ready_heap_data,
		      ClientCompare<&RequestTag::proportion,
				    ReadyOption::raises,
				    true>,
		      B> ready_heap;

      // 入队时检查拒绝策略，选取时检查是否允许提前服务。
      AtLimit          at_limit;
      // 拒绝模式允许上限标签超前的秒数，等于阈值时仍接收。
      RejectThreshold  reject_threshold = 0;

      // 到达间隔足够短时可向前放宽的时间下界，单位为秒。
      double           anticipation_timeout;

      // every request creates a tick
      // 每次尝试入队先推进序号，包括随后被拒绝的尝试。
      Counter tick = 0;

      // performance data collection
      // 按保留堆取出的请求数，在移交时递增。
      size_t reserv_sched_count = 0;
      // 按就绪堆取出的请求数，包含允许提前服务的权重请求。
      size_t prop_sched_count = 0;
      // 此计数声明用于突破上限的调度，本文件的选取分支未单独递增它。
      size_t limit_break_sched_count = 0;

      // 达到该毫秒年龄的采样可用于标记空闲。
      Duration                  idle_age;
      // 删除界限独立于空闲界限，实际删除还要求队列为空。
      Duration                  erase_age;
      // 常规扫描周期，积压消退后恢复该值。
      Duration                  check_time;
      // 按采样时间递增保存入队序号，用一次扫描确定两个老化界限。
      std::deque<MarkPoint>     clean_mark_points;
      // max number of clients to erase at a time
      // 限制一次回调能移除的客户端数，不限制扫描记录数。
      Counter erase_max;
      // unfinished last erase point
      // 上轮达到配额时保留删除界限，下一轮没有新过期点也能继续。
      Counter last_erase_point = 0;

      // NB: All threads declared at end, so they're destructed first!

      // 最后声明使默认定时任务先退出并回收线程，再销毁其访问的堆和锁。
      BackgroundJob cleaning_job;

      // helper function to return the value of a variant if it matches the
      // given type T, or a default value of T otherwise
      // 从策略或秒数二选一的参数中取指定类型，另一项使用默认值。
      template <typename T, typename Variant>
      static T get_or_default(const Variant& param, T default_value) {
	// 按类型试取，类型不匹配时返回空指针而不抛异常。
	const T *p = std::get_if<T>(&param);
	return p ? *p : default_value;
      }

      // COMMON constructor that others feed into; we can accept three
      // different variations of durations
      // 安装配置查询、限速策略和清理周期，派生队列共用这些设置。
      template<typename Rep, typename Per>
      PriorityQueueBase(ClientInfoFunc _client_info_f,
			std::chrono::duration<Rep,Per> _idle_age,
			std::chrono::duration<Rep,Per> _erase_age,
			std::chrono::duration<Rep,Per> _check_time,
			AtLimitParam at_limit_param,
			double _anticipation_timeout) :
	client_info_f(_client_info_f),
	// 若传入的是数值阈值而非枚举，自动选择入队拒绝。
	at_limit(get_or_default(at_limit_param, AtLimit::Reject)),
	// 仅传策略时不额外放宽拒绝时间界限。
	reject_threshold(get_or_default(at_limit_param, RejectThreshold{0})),
	anticipation_timeout(_anticipation_timeout),
	// 三个老化相关时长统一截取到毫秒，调度标签仍按秒计算。
	idle_age(std::chrono::duration_cast<Duration>(_idle_age)),
	erase_age(std::chrono::duration_cast<Duration>(_erase_age)),
	check_time(std::chrono::duration_cast<Duration>(_check_time)),
	erase_max(standard_erase_max),
	// 让后台任务按常规周期调用本队列的清理函数。
	cleaning_job(check_time, std::bind(&PriorityQueueBase::do_clean, this))
      {
	// 删除年龄不能短于空闲年龄，扫描周期须短于空闲年龄。
	assert(_erase_age >= _idle_age);
	assert(_check_time < _idle_age);
	// AtLimit::Reject depends on ImmediateTagCalc
	// 延迟模式下非队首没有真实上限标签，无法在入队时判断拒绝。
	assert(at_limit != AtLimit::Reject || !IsDelayed);
      }

      // 返回当前计算要使用的配置，是否复用缓存由模板开关决定。
      inline const ClientInfo* get_cli_info(ClientRec& client) const {
	// 动态模式可让等待中的请求在升到队首时读到新配置。
	if (is_dynamic_cli_info_f) {
	  client.info = client_info_f(client.client);
	}
	// 静态模式沿用建档或显式刷新时取得的指针。
	return client.info;
      }

      // data_mtx must be held by caller
      // 延迟模式只给即将成为队首的请求计算完整标签。
      RequestTag initial_tag(DelayedTagCalc delayed, ClientRec& client,
			     const ReqParams& params, Time time, Cost cost) {
	// 先用零标签占位，保留原始到达时间和成本，反馈另存于客户端。
	RequestTag tag(0, 0, 0, time, 0, 0, cost);

	// only calculate a tag if the request is going straight to the front
	// 队列原本为空时没有前驱出队来补算，必须当场生成标签。
	if (!client.has_request()) {
	  // 查询该客户端的服务参数，配置提供者须返回有效指针。
	  const ClientInfo* client_info = get_cli_info(client);
	  assert(client_info);
	  // 从上次保留的进度继续，使用本次请求携带的反馈。
	  tag = RequestTag(client.get_req_tag(), *client_info,
			   params, time, cost, anticipation_timeout);

	  // copy tag to previous tag for client
	  // 只有实际算出队首时才更新历史，追加占位节点不会刷新序号。
	  client.update_req_tag(tag, tick);
	}
	return tag;
      }

      // data_mtx must be held by caller
      // 立即模式沿上一次计算结果给每个新请求打标签。
      RequestTag initial_tag(ImmediateTagCalc imm, ClientRec& client,
			     const ReqParams& params, Time time, Cost cost) {
	// calculate the tag unconditionally
	// 按配置策略取当前速率，指针为空会触发断言。
	const ClientInfo* client_info = get_cli_info(client);
	assert(client_info);
	// 即使前面还有排队请求，也要算出本次上限供准入判断。
	RequestTag tag(client.get_req_tag(), *client_info,
		       params, time, cost, anticipation_timeout);

	// copy tag to previous tag for client
	// 先更新历史再由外层检查拒绝条件，拒绝路径没有回滚这一步。
	client.update_req_tag(tag, tick);
	return tag;
      }

      // data_mtx must be held by caller. returns 0 on success. when using
      // AtLimit::Reject, requests that would exceed their limit are rejected
      // with EAGAIN, and the queue will not take ownership of the given
      // 'request' argument
      // 调用方持有队列守卫，在同一临界区内建档、判断准入并接管请求。
      int do_add_request(RequestRef&& request,
			 const C& client_id,
			 const ReqParams& req_params,
			 const Time time,
			 const Cost cost = 1u) {
	// 先分配本次尝试的序号，清理采样据此区分新旧活动。
	++tick;

        // 尝试占用客户端键，已有记录继续使用原来的队列和历史。
        auto insert = client_map.emplace(client_id, ClientRecRef{});
        // 只有新键需要建立记录并向各堆注册一次。
        if (insert.second) {
          // new client entry
	  // 首次查表得到借用的配置地址，由外部维持有效期。
	  const ClientInfo* info = client_info_f(client_id);
	  // 记录先以空闲状态加入各索引，后面再追加首项。
	  auto client_rec = std::make_shared<ClientRec>(client_id, info, tick);
	  // 各堆保存同一记录的引用，独立维护它在不同排序中的位置。
	  resv_heap.push(client_rec);
#if USE_PROP_HEAP
	  prop_heap.push(client_rec);
#endif
	  limit_heap.push(client_rec);
	  ready_heap.push(client_rec);
	  // 把剩余引用移给映射，后续按键即可定位所有堆中的同一对象。
	  insert.first->second = std::move(client_rec);
	}

	// for convenience, we'll create a reference to the shared pointer
	// 新旧客户端从此处共用准入路径。
	ClientRec& client = *insert.first->second;

	// 首次入队或空闲后恢复时重新对齐权重进度，避免与活跃队列脱节。
	if (client.idle) {
	  // We need to do an adjustment so that idle clients compete
	  // fairly on proportional tags since those tags may have
	  // drifted from real-time. Either use the lowest existing
	  // proportion tag -- O(1) -- or the client with the lowest
	  // previous proportion tag -- O(n) where n = # clients.
	  //
	  // So we don't have to maintain a proportional queue that
	  // keeps the minimum on proportional tag alone (we're
	  // instead using a ready queue), we'll have to check each
	  // client.
	  //
	  // The alternative would be to maintain a proportional queue
	  // (define USE_PROP_TAG) and do an O(1) operation here.

	  // Was unable to confirm whether equality testing on
	  // std::numeric_limits<double>::max() is guaranteed, so
	  // we'll use a compile-time calculated trigger that is one
	  // third the max, which should be much larger than any
	  // expected organic value.
	  // 用远大于正常标签的界限排除初始极大值和禁用权重的候选。
	  constexpr double lowest_prop_tag_trigger =
	    std::numeric_limits<double>::max() / 3.0;

	  // 没有合适参照时保留原来的权重偏移。
	  double lowest_prop_tag = std::numeric_limits<double>::max();
	  // 扫描所有记录找最小有效权重进度，就绪堆顶还受就绪位影响。
	  for (auto const &c : client_map) {
	    // don't use ourselves (or anything else that might be
	    // listed as idle) since we're now in the map
	    // 空闲记录自身也待重新对齐，不能作为参照。
	    if (!c.second->idle) {
	      double p;
	      // use either lowest proportion tag or previous proportion tag
	      // 有积压时以当前队首参与竞争的实际值为准。
	      if (c.second->has_request()) {
		p = c.second->next_request().tag.proportion +
		  c.second->prop_delta;
	      } else {
	        // 暂时排空但尚未空闲的客户端沿用历史权重进度。
	        p = c.second->get_req_tag().proportion + c.second->prop_delta;
	      }

	      // 跨客户端保留最靠前的修正值。
	      if (p < lowest_prop_tag) {
		lowest_prop_tag = p;
	      }
	    }
	  }

	  // if this conditional does not fire, it
	  // 只有找到正常范围内的参照才覆盖偏移。
	  if (lowest_prop_tag < lowest_prop_tag_trigger) {
	    // 用参照进度与本次到达时刻之差平移权重比较值。
	    client.prop_delta = lowest_prop_tag - time;
	  }
	  // 此后连续入队复用该偏移，直到清理再次标记空闲。
	  client.idle = false;
	} // if this client was idle

	// 按模板选择立即或延迟计算，返回的标签决定后续准入。
	RequestTag tag = initial_tag(TagCalc{}, client, req_params, time, cost);

	// 仅拒绝模式检查超前量，恰好落在允许界限上仍会入队。
	if (at_limit == AtLimit::Reject &&
            tag.limit > time + reject_threshold) {
	  // if the client is over its limit, reject it here
	  // 返回正的 EAGAIN，此处尚未移走指针，但已更新的记录和历史保留。
	  return EAGAIN;
	}

	// 通过准入后才把独占指针移入该客户端的队尾。
	client.add_request(tag, std::move(request));
	// 空队列转为非空时，原先排在后面的记录现在可参与竞争。
	if (1 == client.requests.size()) {
	  // NB: can the following 4 calls to adjust be changed
	  // promote? Can adding a request ever demote a client in the
	  // heaps?
	  // 各堆依据新队首重新定位这一客户端。
	  resv_heap.adjust(client);
	  limit_heap.adjust(client);
	  ready_heap.adjust(client);
#if USE_PROP_HEAP
	  prop_heap.adjust(client);
#endif
	}

	// 保存最近接收的两项反馈，延迟计算后继时使用这一对值。
	client.cur_rho = req_params.rho;
	client.cur_delta = req_params.delta;

	// 这里对所有成功入队再调整一次，包括刚完成首次调整的客户端。
	resv_heap.adjust(client);
	limit_heap.adjust(client);
	ready_heap.adjust(client);
#if USE_PROP_HEAP
	prop_heap.adjust(client);
#endif
	// 零只表示队列已接收请求，尚未保证可立即服务。
	return 0;
      } // do_add_request

      // data_mtx must be held by caller
      // 延迟模式在移除旧队首后为继任者补算标签。
      void update_next_tag(DelayedTagCalc delayed, ClientRec& top,
			   const RequestTag& tag) {
	// 若已排空则没有继任者，保留现有历史供下次入队。
	if (top.has_request()) {
	  // perform delayed tag calculation on the next request
	  // 取得刚成为队首的占位节点，不能跳到后续请求。
	  ClientReq& next_first = top.next_request();
	  // 动态配置在此重新读取，可能不同于该请求入队时的配置。
	  const ClientInfo* client_info = get_cli_info(top);
	  assert(client_info);
	  // 从刚弹出的标签递推，使用客户端最近的反馈和新队首自己的到达时刻、成本。
	  next_first.tag = RequestTag(tag, *client_info,
				      top.cur_delta, top.cur_rho,
				      next_first.tag.arrival,
				      next_first.tag.cost,
				      anticipation_timeout);
	  // copy tag to previous tag for client
	  // 把新队首记作下一次递推的基线，并记录此时的全局序号。
	  top.update_req_tag(next_first.tag, tick);
	}
      }

      // 立即模式下后继已有完整标签，出队无需再算。
      void update_next_tag(ImmediateTagCalc imm, ClientRec& top,
			   const RequestTag& tag) {
	// the next tag was already calculated on insertion
      }

      // data_mtx should be held when called; top of heap should have
      // a ready request
      // 从指定堆的首个客户端移走一项，恢复各堆次序后同步交付。
      template<typename C1, IndIntruHeapData ClientRec::*C2, typename C3>
      RequestTag pop_process_request(IndIntruHeap<C1, ClientRec, C2, C3, B>& heap,
			       std::function<void(const C& client,
						  const Cost cost,
						  RequestRef& request)> process) {
	// gain access to data
	// 调用方已经选定有请求的堆顶，期间必须保持相同的队列保护。
	ClientRec& top = heap.top();

	// 节点删除前分别保存交付成本、独占指针和后续记账所需的标签。
	Cost request_cost = top.next_request().tag.cost;
	RequestRef request = std::move(top.next_request().request);
	RequestTag tag = top.next_request().tag;

	// pop request and adjust heaps
	// 只移除该客户端的首项，客户端本身继续留在所有堆中。
	top.pop_request();

	// 先补齐继任者的标签，再按新队首调整次序。
	update_next_tag(TagCalc{}, top, tag);

	// 顺序推进或排空后下移保留堆节点，上限堆还需考虑就绪位变化。
	resv_heap.demote(top);
	limit_heap.adjust(top);
#if USE_PROP_HEAP
	prop_heap.demote(top);
#endif
	// 原队首的就绪资格不传给后继，重新下移就绪堆节点。
	ready_heap.demote(top);

	// process
	// 同步回调可移走局部指针，未取走的请求在函数退出时释放。
	process(top.client, request_cost, request);

	// 返回旧标签供权重路径修正保留进度，不再访问已删节点。
	return tag;
      } // pop_process_request


      // data_mtx must be held by caller
      // 延迟模式只修正已经算出保留标签的新队首。
      void reduce_reservation_tags(DelayedTagCalc delayed, ClientRec& client,
                                   const RequestTag& tag) {
	// 没有后继时无需修改队列节点，外层仍会修正历史。
	if (!client.requests.empty()) {
	  // only maintain a tag for the first request
	  auto& r = client.requests.front();
	  // 抵消刚按权重服务的请求所推进的保留间隔，包含它报告的保留增量。
	  r.tag.reservation -=
	    client.info->reservation_inv * (tag.cost + tag.rho);
	}
      }

      // data_mtx should be held when called
      // 立即模式的所有后继都已计入本次推进量，因此全部回退。
      void reduce_reservation_tags(ImmediateTagCalc imm, ClientRec& client,
                                   const RequestTag& tag) {
        // 用当前缓存的保留速率倒数把被移走的成本换成时间偏移。
        double res_offset =
          client.info->reservation_inv * (tag.cost + tag.rho);
	// 每个剩余节点减去相同偏移，维持它们之间的间隔。
	for (auto& r : client.requests) {
	  r.tag.reservation -= res_offset;
	}
      }

      // data_mtx should be held when called
      // 权重服务不消耗保留份额，出队后恢复该客户端的保留进度。
      void reduce_reservation_tags(const C& client_id, const RequestTag& tag) {
	// 出队只删节点且仍受队列守卫保护，此时客户端记录必须存在。
	auto client_it = client_map.find(client_id);

	// means the client was cleaned from map; should never happen
	// as long as cleaning times are long enough
	assert(client_map.end() != client_it);
	ClientRec& client = *client_it->second;
	// 根据算标签的时机选择只修正队首或修正整个队列。
	reduce_reservation_tags(TagCalc{}, client, tag);

	// don't forget to update previous tag
	// 同步修正历史基线，避免后续新请求继承已退回的消耗。
	client.prev_tag.reservation -=
	  client.info->reservation_inv * (tag.cost + tag.rho);
	// 保留时刻变早后向堆顶提升，权重和上限标签保持不变。
	resv_heap.promote(client);
      }


      // data_mtx should be held when called
      // 在给定的绝对时刻选择服务阶段，必要时更新就绪位，实际出队由调用方完成。
      NextReq do_next_request(Time now) {
	// if reservation queue is empty, all are empty (i.e., no
	// active clients)
	// 连客户端记录都没有时，其余堆也没有可检查的堆顶。
	if(resv_heap.empty()) {
	  return NextReq::none();
	}

	// try constraint (reservation) based scheduling

	// 保留堆先于限速检查，已到期的保留服务不依赖就绪位。
	auto& reserv = resv_heap.top();
	// 必须先排除空记录，标签恰好等于当前时刻也算到期。
	if (reserv.has_request() &&
	    reserv.next_request().tag.reservation <= now) {
	  // 直接返回保留堆，留待本轮调用方移交请求。
	  return NextReq(HeapId::reservation);
	}

	// no existing reservations before now, so try weight-based
	// scheduling

	// all items that are within limit are eligible based on
	// priority
	// 没有到期保留请求时，从最早待放行的队首开始扫描。
	auto limits = &limit_heap.top();
	// 只要仍有未就绪且上限已到期的请求，就逐个开放权重竞争资格。
	while (limits->has_request() &&
	       !limits->next_request().tag.ready &&
	       limits->next_request().tag.limit <= now) {
	  // 两个堆共享队首，修改一次标志即可改变两边的比较结果。
	  limits->next_request().tag.ready = true;
	  // 提升到已就绪组，再从上限堆的待检查组下移。
	  ready_heap.promote(*limits);
	  limit_heap.demote(*limits);

	  // 堆顶可能已换成另一个客户端，必须重新读取再判断。
	  limits = &limit_heap.top();
	}

	// 所有到期者都已放行，此时比较带偏移的权重顺序。
	auto& readys = ready_heap.top();
	// 非空、已放行且权重未禁用才可按常规权重规则出队。
	if (readys.has_request() &&
	    readys.next_request().tag.ready &&
	    readys.next_request().tag.proportion < max_tag) {
	  // 权重只决定先后，无需再比较权重标签和当前时间。
	  return NextReq(HeapId::ready);
	}

	// if nothing is schedulable by reservation or
	// proportion/weight, and if we allow limit break, try to
	// schedule something with the lowest proportion tag or
	// alternatively lowest reservation tag.
	// 只有允许突破上限时，才在常规选择失败后提前服务。
	if (at_limit == AtLimit::Allow) {
	  // 先尝试权重有效的堆顶，此处不再要求就绪位为真。
	  if (readys.has_request() &&
	      readys.next_request().tag.proportion < max_tag) {
	    return NextReq(HeapId::ready);
	  // 权重路径不可用时，允许提前取尚未到期的有效保留请求。
	  } else if (reserv.has_request() &&
		     reserv.next_request().tag.reservation < max_tag) {
	    return NextReq(HeapId::reservation);
	  }
	}

	// nothing scheduled; make sure we re-run when next
	// reservation item or next limited item comes up

	// 没有立即候选时，寻找下一个可能改变选择结果的绝对时刻。
	Time next_call = TimeMax;
	// 有待取请求才读取最早保留时刻，空客户端没有队首。
	if (resv_heap.top().has_request()) {
	  next_call =
	    // 忽略零值，以较早的有效时刻缩短等待。
	    min_not_0_time(next_call,
			   resv_heap.top().next_request().tag.reservation);
	}
	// 上限到期也可能让新请求进入权重竞争，因此还要检查上限堆。
	if (limit_heap.top().has_request()) {
	  const auto& next = limit_heap.top().next_request();
	  // 若该队首已经就绪却未被选走，断言要求它的权重通道已禁用。
	  assert(!next.tag.ready || max_tag == next.tag.proportion);
	  // 把上限时刻和保留时刻合并，取两者中更早的非零值。
	  next_call = min_not_0_time(next_call, next.tag.limit);
	}
	// 找到小于初始哨兵的值时只告知复查时间，不弹出请求。
	if (next_call < TimeMax) {
	  return NextReq(next_call);
	} else {
	  // 连复查时间也没有时返回空结果，堆中仍可能留有空记录。
	  return NextReq::none();
	}
      } // do_next_request


      // if possible is not zero and less than current then return it;
      // otherwise return current; the idea is we're trying to find
      // the minimal time but ignoring zero
      // 合并唤醒候选时把零视为未设置，避免它覆盖已有时间。
      static inline const Time& min_not_0_time(const Time& current,
					       const Time& possible) {
	return TimeZero == possible ? current : std::min(current, possible);
      }


      /*
       * This is being called regularly by cleaning_job. Every time it's
       * called it notes the time and delta counter (mark point) in a
       * deque. It also looks at the deque to find the most recent
       * mark point that is older than clean_age. It then walks the
       * map and delete all server entries that were last used before
       * that mark point.
       */
      // 周期清理将时间年龄换成序号界限，区分可删除和只需重新对齐的记录。
      void do_clean() {
	TimePoint now = std::chrono::steady_clock::now();
	// 与入队和出队共用守卫，避免各堆删除到一半时记录又被使用。
	DataGuard g(data_mtx);
	// 保存当前序号，让之后的扫描可按采样时刻判定活动范围。
	clean_mark_points.emplace_back(MarkPoint(now, tick));

	// first erase the super-old client records

	// 上轮若达到删除配额，从保留的界限继续检查遗漏记录。
	Counter erase_point = last_erase_point;
	auto point = clean_mark_points.front();
	// 从最旧采样开始消费已达到删除年龄的点，新点留作后续判断。
	while (point.first <= now - erase_age) {
	  // 每次覆盖使最终界限对应最近一个过期采样。
	  last_erase_point = point.second;
	  erase_point = last_erase_point;
	  // 丢弃已消费的点，正的删除年龄使本轮新采样仍在队中。
	  clean_mark_points.pop_front();
	  point = clean_mark_points.front();
	}

	// 零表示尚未在剩余采样中找到可用的空闲界限。
	Counter idle_point = 0;
	// 按时间从旧到新查找已达到空闲年龄的最后一个点。
	for (auto i : clean_mark_points) {
	  // 尚未达到删除年龄的采样也可能已满足空闲年龄。
	  if (i.first <= now - idle_age) {
	    idle_point = i.second;
	  } else {
	    // 后面的点更晚，无需继续扫描。
	    break;
	  }
	}

	// 每轮重新统计删除数量，标记空闲不占删除配额。
	Counter erased_num = 0;
	// 两个界限都无效时不遍历客户端表。
	if (erase_point > 0 || idle_point > 0) {
	  // 逐项判定，删除额度用尽后仍继续检查其余记录能否标为空闲。
	  for (auto i = client_map.begin(); i != client_map.end(); /* empty */) {
	    // 先推进遍历位置，当前映射项可能马上被删除。
	    auto i2 = i++;
	    // 只有无排队请求、删除界限有效、未超配额且序号足够旧时才可移除。
	    if (!(i2->second->has_request()) &&
		erase_point &&
	        erased_num < erase_max &&
	        i2->second->last_tick <= erase_point) {
	      // 先移除各堆持有的引用，映射仍保留查找所需的记录。
	      delete_from_heaps(i2->second);
	      // 全部索引解除后再删除映射，下一次入队会重新建档。
	      client_map.erase(i2);
	      erased_num++;
	    // 未删除的旧记录可被标为空闲，这条分支没有要求队列已空。
	    } else if (idle_point && i2->second->last_tick <= idle_point) {
	      // 下次入队时重新对齐权重，此处不丢弃任何待处理请求。
	      i2->second->idle = true;
	    }
	  } // for

	  // 默认恢复配置的常规检查间隔。
	  auto wperiod = check_time;
	  // 达到单轮上限时保留删除界限，缩短下次扫描的等待时间。
	  if (erased_num >= erase_max) {
	    wperiod = duration_cast<milliseconds>(aggressive_check_time);
	  } else {
	    // clean finished, refresh
	    // 本轮未用满配额，后续删除需等新的过期采样。
	    last_erase_point = 0;
	  }
	  // 默认定时器在自身锁内调用清理，这里更新的是下一轮等待周期。
	  cleaning_job.try_update(wperiod);
	} // if
      } // do_clean


      // data_mtx must be held by caller
      // 用当前堆对应的位置字段定位客户端，只解除该堆的引用。
      template<IndIntruHeapData ClientRec::*C1,typename C2>
      void delete_from_heap(ClientRecRef& client,
			    c::IndIntruHeap<ClientRecRef,ClientRec,C1,C2,B>& heap) {
	// 从记录内的索引取迭代器，避免重新扫描堆。
	auto i = heap.at(client);
	// 移除时由堆恢复顺序并维护受影响节点的位置。
	heap.remove(i);
      }


      // data_mtx must be held by caller
      // 在映射仍持有记录时，逐一解除它在所有调度堆中的注册。
      void delete_from_heaps(ClientRecRef& client) {
	// 保留堆及启用时的纯权重堆都持有此记录。
	delete_from_heap(client, resv_heap);
#if USE_PROP_HEAP
	delete_from_heap(client, prop_heap);
#endif
	// 上限和就绪索引也必须移除，否则空记录会继续被引用。
	delete_from_heap(client, limit_heap);
	delete_from_heap(client, ready_heap);
      }
    }; // class PriorityQueueBase


    // 拉取接口由调用方决定何时复查，OSD 使用延迟计算、动态配置和二叉堆。
    template<typename C, typename R, bool IsDelayed=false, bool U1=false,
	     unsigned B=2, typename BackgroundJob=RunEvery>
    class PullPriorityQueue : public PriorityQueueBase<
      C,R,IsDelayed,U1,B,BackgroundJob> {
      // 沿用基类的队列守卫、请求所有权和堆选择规则。
      using super = PriorityQueueBase<C,R,IsDelayed,U1,B,BackgroundJob>;

    public:

      // When a request is pulled, this is the return type.
      // 拉取结果需先检查类型，再访问请求或时间载荷。
      struct PullReq {
	// 只有实际出队时才交付这组服务信息。
	struct Retn {
	  // 客户端键用于归属本次调度及修正保留进度。
	  C                          client;
	  // 接收者取得请求的独占所有权，队列不再持有它。
	  typename super::RequestRef request;
	  // 记录选中的是保留阶段还是按权重服务的阶段。
	  PhaseType                  phase;
	  // 保存调度使用的成本，可能与原始操作大小不同。
	  Cost                       cost;
	};

	// 空结果由此字段判定，不能仅凭变体的默认分支推断。
	typename super::NextReqType   type;
	// 可立即取出时保存请求，否则可保存复查的绝对秒数。
	std::variant<Retn,Time>     data;

	// 无候选时不得继续取载荷。
	bool is_none() const { return type == super::NextReqType::none; }

	// 只有返回请求的分支可以访问出队记录。
	bool is_retn() const { return type == super::NextReqType::returning; }
	// 返回结果内部的引用，调用方可在结果销毁前移走请求。
	Retn& get_retn() {
	  return std::get<Retn>(data);
	}

	// 未来分支表示本轮没有移走请求，调用方需要稍后重试。
	bool is_future() const { return type == super::NextReqType::future; }
	// 返回与系统实时时钟同基准的绝对秒数，不能当成等待时长。
	Time getTime() const { return std::get<Time>(data); }
      };


#ifdef PROFILE
      ProfileTimer<std::chrono::nanoseconds> pull_request_timer;
      ProfileTimer<std::chrono::nanoseconds> add_request_timer;
#endif

      // 调用方可分别设置空闲、删除与检查周期，并指定限速策略和预期窗口。
      template<typename Rep, typename Per>
      PullPriorityQueue(typename super::ClientInfoFunc _client_info_f,
			std::chrono::duration<Rep,Per> _idle_age,
			std::chrono::duration<Rep,Per> _erase_age,
			std::chrono::duration<Rep,Per> _check_time,
			AtLimitParam at_limit_param = AtLimit::Wait,
			double _anticipation_timeout = 0.0) :
	// 基类负责转换时长和校验延迟模式与拒绝策略的兼容性。
	super(_client_info_f,
	      _idle_age, _erase_age, _check_time,
	      at_limit_param, _anticipation_timeout)
      {
	// empty
      }


      // pull convenience constructor
      // 简化入口沿用标准老化周期，默认超限时等待。
      PullPriorityQueue(typename super::ClientInfoFunc _client_info_f,
			AtLimitParam at_limit_param = AtLimit::Wait,
			double _anticipation_timeout = 0.0) :
	PullPriorityQueue(_client_info_f,
			  standard_idle_age,
			  standard_erase_age,
			  standard_check_time,
			  at_limit_param,
			  _anticipation_timeout)
      {
	// empty
      }


      // 接收请求右值引用和跨服务器反馈，以当前时刻计入队。
      int add_request(R&& request,
		      const C& client_id,
		      const ReqParams& req_params,
		      const Cost cost = 1u) {
	// 先移入新建对象再尝试准入，即使拒绝也不会把内容移回原对象。
	return add_request(typename super::RequestRef(new R(std::move(request))),
			   client_id,
			   req_params,
			   get_time(),
			   cost);
      }


      // OSD 的 mClock 普通队列以调度标识和缩放成本调用此重载，不传跨服务器反馈。
      // PG 等到映射后通过外层 enqueue_front 重排客户端请求，不经过这里重新计费。
      int add_request(R&& request,
		      const C& client_id,
		      const Cost cost = 1u) {
	// 默认构造使总增量和保留增量均为零，标签仍计入本次成本。
	static const ReqParams null_req_params;
	// 把操作移入独占对象，并采集本次进入调度器的系统时间。
	return add_request(typename super::RequestRef(new R(std::move(request))),
			   client_id,
			   null_req_params,
			   get_time(),
			   cost);
      }


      // 允许调用方显式指定到达时刻，单位和后续拉取时间必须一致。
      int add_request_time(R&& request,
			   const C& client_id,
			   const ReqParams& req_params,
			   const Time time,
			   const Cost cost = 1u) {
	// 移动请求本体后沿用指定时刻，避免重新采样改变标签。
	return add_request(typename super::RequestRef(new R(std::move(request))),
			   client_id,
			   req_params,
			   time,
			   cost);
      }


      // 已持有独占指针时直接转交，并保留调用方提供的反馈。
      int add_request(typename super::RequestRef&& request,
		      const C& client_id,
		      const ReqParams& req_params,
		      const Cost cost = 1u) {
	// 只补充当前到达时间，实际是否接管由准入结果决定。
	return add_request(std::move(request), client_id, req_params, get_time(), cost);
      }


      // 独占指针也可省略反馈，只按请求成本推进标签。
      int add_request(typename super::RequestRef&& request,
		      const C& client_id,
		      const Cost cost = 1u) {
	// 共用只读的零增量参数，不调用客户端跟踪器。
	static const ReqParams null_req_params;
	// 采样系统时间后转到统一加锁入口。
	return add_request(std::move(request), client_id, null_req_params, get_time(), cost);
      }


      // this does the work; the versions above provide alternate interfaces
      // 所有拉取队列的入队重载最终在这里提交参数并返回准入结果。
      int add_request(typename super::RequestRef&& request,
		      const C& client_id,
		      const ReqParams& req_params,
		      const Time time,
		      const Cost cost = 1u) {
	// 常规构建从查找客户端到重排各堆全程持锁，清理和拉取不能插入。
	typename super::DataGuard g(this->data_mtx);
#ifdef PROFILE
	add_request_timer.start();
#endif
	// 准入成功才把指针移入节点，具名独占指针在拒绝时仍由调用方持有。
	int r = super::do_add_request(std::move(request),
				      client_id,
				      req_params,
				      time,
				      cost);
	// no call to schedule_request for pull version
#ifdef PROFILE
	add_request_timer.stop();
#endif
	// 原样返回零或正的 EAGAIN，队列不代替调用方重试。
	return r;
      }


      // 使用当前系统时间判断保留和上限标签是否已到期。
      inline PullReq pull_request() {
	return pull_request(get_time());
      }


      // 尝试拉取至多一个请求，未来结果由外层负责等待和重新调用。
      PullReq pull_request(const Time now) {
	PullReq result;
	// 选堆、移除队首和修正保留进度共享临界区，防止两个调用者取到同一项。
	typename super::DataGuard g(this->data_mtx);
#ifdef PROFILE
	pull_request_timer.start();
#endif

	// 先更新到期状态并选堆，尚未转移请求所有权。
	typename super::NextReq next = super::do_next_request(now);
	// 先写结果类型，空结果直接返回也能被正确识别。
	result.type = next.type;
	switch(next.type) {
	// 没有候选和复查时刻，此时不使用默认构造的变体载荷。
	case super::NextReqType::none:
	  return result;
	// 只把绝对时间交给调用方，OSD 工作线程释放分片锁等待后再尝试出队。
	case super::NextReqType::future:
	  result.data = next.when_ready;
	  return result;
	// 只有立即可取的结果才继续读取堆标识。
	case super::NextReqType::returning:
	  // to avoid nesting, break out and let code below handle this case
	  break;
	default:
	  // 未知结果类型违反内部选择契约。
	  assert(false);
	}

	// we'll only get here if we're returning an entry

	// 为两种服务阶段构造同步交付回调，结果对象在本次调用内始终有效。
	auto process_f =
	  [&] (PullReq& pull_result, PhaseType phase) ->
	  std::function<void(const C&,
			     uint64_t,
			     typename super::RequestRef&)> {
	  // 按值保留选中的阶段，按引用写回本次拉取结果。
	  return [&pull_result, phase](const C& client,
				       const Cost request_cost,
				       typename super::RequestRef& request) {
	    // 将独占指针连同客户端、阶段和成本移交给结果对象。
	    pull_result.data = typename PullReq::Retn{ client,
						       std::move(request),
						       phase,
						       request_cost };
	  };
	};

	// 按刚才选出的堆取首项，不能重新按当前时间选择。
	switch(next.heap_id) {
	case super::HeapId::reservation:
	  // 按保留份额服务时保留已经推进的标签，无需退回间隔。
	  (void) super::pop_process_request(this->resv_heap,
				     process_f(result,
					       PhaseType::reservation));
	  // 统计的是已移交的保留请求，不能据此判断底层操作已完成。
	  ++this->reserv_sched_count;
	  break;
	case super::HeapId::ready:
	  {
	    // 权重路径还需要刚弹出节点的标签来计算退回量。
	    auto tag = super::pop_process_request(this->ready_heap,
				     process_f(result, PhaseType::priority));
	    // need to use retn temporarily
	    // 从交付结果取客户端键，此时原队首节点已销毁。
	    auto& retn = std::get<typename PullReq::Retn>(result.data);
	    // 修正该客户端后续请求的保留时间，使权重服务不占保留份额。
	    super::reduce_reservation_tags(retn.client, tag);
	  }
	  // 在完成本轮调度记账后增加权重服务次数。
	  ++this->prop_sched_count;
	  break;
	default:
	  // 上限堆没有直接出队路径，其他堆标识均不符合契约。
	  assert(false);
	}

#ifdef PROFILE
	pull_request_timer.stop();
#endif
	// 返回时释放队列守卫，后续执行及完成通知由接收方负责。
	return result;
      } // pull_request


    protected:


      // data_mtx should be held when called; unfortunately this
      // function has to be repeated in both push & pull
      // specializations
      // 此辅助入口尝试转发当前时间，实际拉取路径直接调用基类的选择函数。
      typename super::NextReq next_request() {
	return next_request(get_time());
      }
    }; // class PullPriorityQueue

// 下方条件编译区提供推送接口，OSD 的拉取路径不启动这里的调度线程。
// 推送队列先安装容量检查和交付回调，再启动线程，析构时置退出标志并通知、等待线程结束。
// 入队成功和外部通知请求完成都会在数据锁内尝试调度，拒绝入队不会触发交付。
// 容量回调返回假时本轮没有候选，返回真才按保留、上限和权重选择请求。
// 提交时同步调用接收方移交独占指针，权重路径随后回退保留进度，回调不能重入同一数据锁。
// 未来结果交给定时线程，只在尚未设时或新时刻更早时更新并通知条件变量。
// 线程释放定时锁后才获取数据锁重新调度，避免与持数据锁登记唤醒的路径反向取锁。
// 定时等待的谓词在唤醒时刻为正时已成立，不能据此推断线程一定睡到指定时刻。
#ifndef WITH_CRIMSON
    // TODO: PushPriorityQueue is not ported to seastar yet
    // PUSH version
    template<typename C, typename R, bool IsDelayed=false, bool U1=false, unsigned B=2>
    class PushPriorityQueue : public PriorityQueueBase<C,R,IsDelayed,U1,B> {

    protected:

      using super = PriorityQueueBase<C,R,IsDelayed,U1,B>;

    public:

      // a function to see whether the server can handle another request
      using CanHandleRequestFunc = std::function<bool(void)>;

      // a function to submit a request to the server; the second
      // parameter is a callback when it's completed
      using HandleRequestFunc =
	std::function<void(const C&,typename super::RequestRef,PhaseType,uint64_t)>;

    protected:

      CanHandleRequestFunc can_handle_f;
      HandleRequestFunc    handle_f;
      // for handling timed scheduling
      bool finishing = false;
      std::mutex  sched_ahead_mtx;
      std::condition_variable sched_ahead_cv;
      Time sched_ahead_when = TimeZero;

#ifdef PROFILE
    public:
      ProfileTimer<std::chrono::nanoseconds> add_request_timer;
      ProfileTimer<std::chrono::nanoseconds> request_complete_timer;
    protected:
#endif

      // NB: threads declared last, so constructed last and destructed first

      std::thread sched_ahead_thd;

    public:

      // push full constructor
      template<typename Rep, typename Per>
      PushPriorityQueue(typename super::ClientInfoFunc _client_info_f,
			CanHandleRequestFunc _can_handle_f,
			HandleRequestFunc _handle_f,
			std::chrono::duration<Rep,Per> _idle_age,
			std::chrono::duration<Rep,Per> _erase_age,
			std::chrono::duration<Rep,Per> _check_time,
			AtLimitParam at_limit_param = AtLimit::Wait,
			double anticipation_timeout = 0.0) :
	super(_client_info_f,
	      _idle_age, _erase_age, _check_time,
	      at_limit_param, anticipation_timeout)
      {
	can_handle_f = _can_handle_f;
	handle_f = _handle_f;
	sched_ahead_thd = std::thread(&PushPriorityQueue::run_sched_ahead, this);
      }


      // push convenience constructor
      PushPriorityQueue(typename super::ClientInfoFunc _client_info_f,
			CanHandleRequestFunc _can_handle_f,
			HandleRequestFunc _handle_f,
			AtLimitParam at_limit_param = AtLimit::Wait,
			double _anticipation_timeout = 0.0) :
	PushPriorityQueue(_client_info_f,
			  _can_handle_f,
			  _handle_f,
			  standard_idle_age,
			  standard_erase_age,
			  standard_check_time,
			  at_limit_param,
			  _anticipation_timeout)
      {
	// empty
      }


      ~PushPriorityQueue() {
	{
	  std::lock_guard<std::mutex> l(sched_ahead_mtx);
	  finishing = true;
	  sched_ahead_cv.notify_one();
	}
	sched_ahead_thd.join();
      }

    public:

      int add_request(R&& request,
		      const C& client_id,
		      const ReqParams& req_params,
		      const Cost cost = 1u) {
	return add_request(typename super::RequestRef(new R(std::move(request))),
			   client_id,
			   req_params,
			   get_time(),
			   cost);
      }


      int add_request(typename super::RequestRef&& request,
		      const C& client_id,
		      const ReqParams& req_params,
		      const Cost cost = 1u) {
	return add_request(std::move(request), client_id, req_params, get_time(), cost);
      }


      int add_request_time(const R& request,
			   const C& client_id,
			   const ReqParams& req_params,
			   const Time time,
			   const Cost cost = 1u) {
	return add_request(typename super::RequestRef(new R(request)),
			   client_id,
			   req_params,
			   time,
			   cost);
      }


      int add_request(typename super::RequestRef&& request,
		      const C& client_id,
		      const ReqParams& req_params,
		      const Time time,
		      const Cost cost = 1u) {
	typename super::DataGuard g(this->data_mtx);
#ifdef PROFILE
	add_request_timer.start();
#endif
	int r = super::do_add_request(std::move(request),
				      client_id,
				      req_params,
				      time,
				      cost);
        if (r == 0) {
	  (void) schedule_request();
        }
#ifdef PROFILE
	add_request_timer.stop();
#endif
	return r;
      }


      void request_completed() {
	typename super::DataGuard g(this->data_mtx);
#ifdef PROFILE
	request_complete_timer.start();
#endif
	(void) schedule_request();
#ifdef PROFILE
	request_complete_timer.stop();
#endif
      }

    protected:

      // data_mtx should be held when called; furthermore, the heap
      // should not be empty and the top element of the heap should
      // not be already handled
      //
      // NOTE: the use of "super::ClientRec" in either the template
      // construct or as a parameter to submit_top_request generated
      // a compiler error in g++ 4.8.4, when ClientRec was
      // "protected" rather than "public". By g++ 6.3.1 this was not
      // an issue. But for backwards compatibility
      // PriorityQueueBase::ClientRec is public.
      template<typename C1,
	       IndIntruHeapData super::ClientRec::*C2,
	       typename C3,
	       unsigned B4>
      typename super::RequestMeta
      submit_top_request(IndIntruHeap<C1,typename super::ClientRec,C2,C3,B4>& heap,
			 PhaseType phase) {
	C client_result;
	RequestTag tag = super::pop_process_request(heap,
				   [this, phase, &client_result]
				   (const C& client,
				    const Cost request_cost,
				    typename super::RequestRef& request) {
				     client_result = client;
				     handle_f(client, std::move(request), phase, request_cost);
				   });
	typename super::RequestMeta req(client_result, tag);
	return req;
      }


      // data_mtx should be held when called
      void submit_request(typename super::HeapId heap_id) {
	switch(heap_id) {
	case super::HeapId::reservation:
	  // don't need to note client
	  (void) submit_top_request(this->resv_heap, PhaseType::reservation);
	  // unlike the other two cases, we do not reduce reservation
	  // tags here
	  ++this->reserv_sched_count;
	  break;
	case super::HeapId::ready:
	  {
	    auto req = submit_top_request(this->ready_heap, PhaseType::priority);
	    super::reduce_reservation_tags(req.client_id, req.tag);
	  }
	  ++this->prop_sched_count;
	  break;
	default:
	  assert(false);
	}
      } // submit_request


      // data_mtx should be held when called; unfortunately this
      // function has to be repeated in both push & pull
      // specializations
      typename super::NextReq next_request() {
	return next_request(get_time());
      }


      // data_mtx should be held when called; overrides member
      // function in base class to add check for whether a request can
      // be pushed to the server
      typename super::NextReq next_request(Time now) {
	if (!can_handle_f()) {
	  typename super::NextReq result;
	  result.type = super::NextReqType::none;
	  return result;
	} else {
	  return super::do_next_request(now);
	}
      } // next_request


      // data_mtx should be held when called
      typename super::NextReqType schedule_request() {
	typename super::NextReq next_req = next_request();
	switch (next_req.type) {
	case super::NextReqType::none:
	  break;
	case super::NextReqType::future:
	  sched_at(next_req.when_ready);
	  break;
	case super::NextReqType::returning:
	  submit_request(next_req.heap_id);
	  break;
	default:
	  assert(false);
	}
	return next_req.type;
      }


      // this is the thread that handles running schedule_request at
      // future times when nothing can be scheduled immediately
      void run_sched_ahead() {
	std::unique_lock<std::mutex> l(sched_ahead_mtx);

	while (!this->finishing) {
	  // predicate for cond.wait()
	  const auto pred = [this] () -> bool {
	    return this->finishing || sched_ahead_when > TimeZero;
	  };

	  if (TimeZero == sched_ahead_when) {
	    sched_ahead_cv.wait(l, pred);
	  } else {
	    // cast from Time -> duration<Time> -> Duration -> TimePoint
	    const auto until = typename super::TimePoint{
		duration_cast<typename super::Duration>(
		    std::chrono::duration<Time>{sched_ahead_when})};
	    sched_ahead_cv.wait_until(l, until, pred);
	    sched_ahead_when = TimeZero;
	    if (this->finishing) return;

	    l.unlock();
	    if (!this->finishing) {
	      do {
 	        typename super::DataGuard g(this->data_mtx);
 	        if (schedule_request() == super::NextReqType::future)
 	          break;
	      } while (!this->empty());
 	    }
	    l.lock();
	  }
	}
      }


      void sched_at(Time when) {
	std::lock_guard<std::mutex> l(sched_ahead_mtx);
	if (this->finishing) return;
	if (TimeZero == sched_ahead_when || when < sched_ahead_when) {
	  sched_ahead_when = when;
	  sched_ahead_cv.notify_one();
	}
      }
    }; // class PushPriorityQueue
#endif // !WITH_CRIMSON
  } // namespace dmclock
} // namespace crimson
