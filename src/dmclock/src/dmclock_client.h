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

#include <map>
#include <deque>
#include <chrono>
#include <thread>
#include <mutex>
#include <condition_variable>

#include "../support/src/run_every.h"
#include "dmclock_util.h"
#include "dmclock_recs.h"


namespace crimson {
  namespace dmclock {

    // OrigTracker is a best-effort implementation of the the original
    // dmClock calculations of delta and rho. It adheres to an
    // interface, implemented via a template type, that allows it to
    // be replaced with an alternative. The interface consists of the
    // static create, prepare_req, resp_update, and get_last_delta
    // functions.
    // 每个目标服务器保留一份快照，发送时只报告其他服务器完成的工作量。
    class OrigTracker {
      // 上次向此目标取参数时的全局完成成本。
      Counter   delta_prev_req;
      // 同一时刻由保留份额服务的累计成本。
      Counter   rho_prev_req;
      // 此目标在两次取参之间返回的成本，下一次要从全局增量中扣除。
      uint32_t  my_delta;
      // 本地扣减项中只有保留阶段的响应才计入这一项。
      uint32_t  my_rho;

    public:

      // 以建档时的全局值为起点，建档前的响应不参与差分。
      OrigTracker(Counter global_delta,
		  Counter global_rho) :
	delta_prev_req(global_delta),
	rho_prev_req(global_rho),
	my_delta(0),
	my_rho(0)
      { /* empty */ }

      // 统一工厂让服务跟踪器无需区分具体的记账策略。
      static inline OrigTracker create(Counter the_delta, Counter the_rho) {
	return OrigTracker(the_delta, the_rho);
      }

      // 取出本轮增量后立即开启下一轮，连续取参可能得到两个零。
      inline ReqParams prepare_req(Counter& the_delta, Counter& the_rho) {
	// 全局增长包含本服务器的响应，减去它们以免服务器重复计费。
	Counter delta_out = the_delta - delta_prev_req - my_delta;
	// 保留部分独立做差，按权重服务的响应不会推进它。
	Counter rho_out = the_rho - rho_prev_req - my_rho;
	// 两个快照必须来自同一轮，调用方持锁排除响应插入。
	delta_prev_req = the_delta;
	rho_prev_req = the_rho;
	// 已扣除的本地成本不能留到下次再扣。
	my_delta = 0;
	my_rho = 0;
	// 累计值为 64 位，请求字段只保留差值的低 32 位。
	return ReqParams(uint32_t(delta_out), uint32_t(rho_out));
      }

      // 按响应携带的调度阶段，同时维护全局累计值和此目标的扣减项。
      inline void resp_update(PhaseType phase,
			      Counter& the_delta,
			      Counter& the_rho,
			      Cost cost) {
	// 每个响应按成本记账，成本为一时才等价于响应数。
	the_delta += cost;
	my_delta += cost;
	// 只有消耗保留份额的服务才同时增加两处保留计数。
	if (phase == PhaseType::reservation) {
	  the_rho += cost;
	  my_rho += cost;
	}
      }

      // 清理依据是上次取参的全局快照，单独收到响应不会刷新它。
      inline Counter get_last_delta() const {
	return delta_prev_req;
      }
    }; // struct OrigTracker


    // BorrowingTracker always returns a positive delta and rho. If
    // not enough responses have come in to allow that, we will borrow
    // a future response and repay it later.
    // 此策略用未来完成量补足当前的最小增量，两个维度各自还账。
    class BorrowingTracker {
      // 全部响应成本的上次采样值，包含目标自身的响应。
      Counter delta_prev_req;
      // 只对保留阶段的累计值采样。
      Counter rho_prev_req;
      // 已提前报告、尚未从实际总增量扣回的成本。
      Counter delta_borrow;
      // 保留增量的欠额不能用普通权重响应偿还。
      Counter rho_borrow;

    public:

      // 新目标从当前累计值开始，两项均无历史欠额。
      BorrowingTracker(Counter global_delta, Counter global_rho) :
	delta_prev_req(global_delta),
	rho_prev_req(global_rho),
	delta_borrow(0),
	rho_borrow(0)
      { /* empty */ }

      // 建档时只复制快照，不改变共享计数。
      static inline BorrowingTracker create(Counter the_delta,
					    Counter the_rho) {
	return BorrowingTracker(the_delta, the_rho);
      }

      // 从本轮实际增量偿还欠额，同时给本次请求至少留一单位。
      inline Counter calc_with_borrow(const Counter& global,
				      const Counter& previous,
				      Counter& borrow) {
	// 上轮预借没有写入全局值，因此差值只包含真实响应。
	Counter result = global - previous;
	// 没有新增成本时先记一单位欠额，仍向服务器报告一。
	if (0 == result) {
	  // if no replies have come in, borrow one from the future
	  ++borrow;
	  return 1;
	// 只有增量严格大于欠额时，才能一次还清且仍有余量。
	} else if (result > borrow) {
	  // if we can give back all of what we borrowed, do so
	  result -= borrow;
	  // 本次已扣净旧欠额，下一轮只看新增长。
	  borrow = 0;
	  return result;
	} else {
	  // can only return part of what was borrowed in order to
	  // return positive
	  // 增量刚好等于欠额时也要留一单位，余欠仍为一。
	  borrow = borrow - result + 1;
	  return 1;
	}
      }

      // 以两个独立的欠额计算请求参数，不能共用一次扣减。
      inline ReqParams prepare_req(Counter& the_delta, Counter& the_rho) {
	// 总成本可以用任意阶段的响应偿还。
	Counter delta_out =
	  calc_with_borrow(the_delta, delta_prev_req, delta_borrow);
	// 保留成本只使用保留计数的增长。
	Counter rho_out =
	  calc_with_borrow(the_rho, rho_prev_req, rho_borrow);
	// 快照保存实际累计值，预借的部分只留在欠额字段。
	delta_prev_req = the_delta;
	rho_prev_req = the_rho;
	// 两个结果各自缩窄后仍须满足请求参数的大小约束。
	return ReqParams(uint32_t(delta_out), uint32_t(rho_out));
      }

      // 响应只增加共享计数，等各目标下次取参时再结算欠额。
      inline void resp_update(PhaseType phase,
			      Counter& the_delta,
			      Counter& the_rho,
			      Counter cost) {
	// 不扣除当前目标自身的贡献，这一点与原始策略不同。
	the_delta += cost;
	// 权重阶段只增加总成本。
	if (phase == PhaseType::reservation) {
	  the_rho += cost;
	}
      }

      // 清理只比较实际累计值的快照，欠额不延长记录寿命。
      inline Counter get_last_delta() const {
	return delta_prev_req;
      }
    }; // struct BorrowingTracker


    /*
     * S is server identifier type
     *
     * T is the server info class that adheres to ServerTrackerIfc
     * interface
     */
    // 同一客户端跨服务器累计响应，以服务器标识隔离取参历史。
    template<typename S, typename T = OrigTracker>
    class ServiceTracker {
      // we don't want to include gtest.h just for FRIEND_TEST
      friend class dmclock_client_server_erase_Test;

      // 清理使用单调时钟，避免系统时间校正改变记录年龄。
      using TimePoint = decltype(std::chrono::steady_clock::now());
      // 清理年龄保存为毫秒，转换时舍去不足一毫秒的部分。
      using Duration = std::chrono::milliseconds;
      // 用一次定时采样把时间界限换成全局成本界限。
      using MarkPoint = std::pair<TimePoint,Counter>;

      // 所有服务器的响应成本共享此累计值，初值一留出零哨兵。
      Counter                 delta_counter; // # reqs completed
      // 全部响应中走保留阶段的累计成本也从一开始。
      Counter                 rho_counter;   // # reqs completed via reservation
      // 每个服务器标识对应一个独立策略实例。
      std::map<S,T>           server_map;
      // 取参、响应和清理共用此锁，避免快照与局部扣减跨轮错配。
      mutable std::mutex      data_mtx;      // protects Counters and map

      // 离开作用域时解锁，覆盖提前返回参数的路径。
      using DataGuard = std::lock_guard<decltype(data_mtx)>;

      // clean config

      // 采样按时间从旧到新排列，过期后从队首移除。
      std::deque<MarkPoint>     clean_mark_points;
      // 采样至少经过这段时间才能充当淘汰界限。
      Duration                  clean_age;     // age at which server tracker cleaned

      // NB: All threads declared at end, so they're destructed firs!

      // 最后声明使定时任务先析构并等待线程退出，再销毁锁和映射。
      std::unique_ptr<RunEvery> cleaning_job;


    public:

      // we have to start the counters at 1, as 0 is used in the
      // cleaning process
      // 分别指定扫描间隔和记录年龄，年龄转成毫秒后须为正才能保留最新采样。
      template<typename Rep, typename Per>
      ServiceTracker(std::chrono::duration<Rep,Per> _clean_every,
		     std::chrono::duration<Rep,Per> _clean_age) :
	delta_counter(1),
	rho_counter(1),
	clean_age(std::chrono::duration_cast<Duration>(_clean_age))
      {
	// 计数和年龄已初始化，后台线程可按指定周期回调本对象。
	cleaning_job =
	  std::unique_ptr<RunEvery>(
	    new RunEvery(_clean_every,
			 std::bind(&ServiceTracker::do_clean, this)));
      }


      // the reason we're overloading the constructor rather than
      // using default values for the arguments is so that callers
      // have to either use all defaults or specify all timings; with
      // default arguments they could specify some without others
      // 默认每五分钟采样一次，用至少十分钟前的快照清理。
      ServiceTracker() :
	ServiceTracker(std::chrono::minutes(5), std::chrono::minutes(10))
      {
	// empty
      }


      /*
       * Incorporates the response data received into the counters.
       */
      // 将一次响应归到来源服务器，未传成本时按一单位累计。
      void track_resp(const S& server_id,
		      const PhaseType& phase,
		      Counter request_cost = 1u) {
	// 从查表到更新计数始终持锁，防止清理删除正在更新的记录。
	DataGuard g(data_mtx);

	auto it = server_map.find(server_id);
	// 迟到响应可能找不到已回收的目标，也可能先于首次取参。
	if (server_map.end() == it) {
	  // this code can only run if a request did not precede the
	  // response or if the record was cleaned up b/w when
	  // the request was made and now
	  // 用计入本次响应之前的全局值重建基线。
	  auto i = server_map.emplace(server_id,
				      T::create(delta_counter, rho_counter));
	  it = i.first;
	}
	// 由策略决定是否还需在本目标记录可扣减的成本。
	it->second.resp_update(phase, delta_counter, rho_counter, request_cost);
      }

      /*
       * Returns the ReqParams for the given server.
       */
      // 发送前按目标取得参数，此调用本身就会推进该目标的记账窗口。
      ReqParams get_req_params(const S& server) {
	// 串行化同一目标的连续取参，避免重复报告同一批响应。
	DataGuard g(data_mtx);
	auto it = server_map.find(server);
	// 首次访问或清理后重访都没有可用的历史差值。
	if (server_map.end() == it) {
	  // 先把当前全局值存作下轮差分起点。
	  server_map.emplace(server,
			     T::create(delta_counter, rho_counter));
	  // 首次固定报告一对一，不经过预借策略也不产生欠额。
	  return ReqParams(1, 1);
	} else {
	  // 已有记录才按具体策略结算并更新快照。
	  return it->second.prepare_req(delta_counter, rho_counter);
	}
      }

    private:

      /*
       * This is being called regularly by RunEvery. Every time it's
       * called it notes the time and delta counter (mark point) in a
       * deque. It also looks at the deque to find the most recent
       * mark point that is older than clean_age. It then walks the
       * map and delete all server entries that were last used before
       * that mark point.
       */
      // 定期把服务器的取参快照与过期采样比较，回收符合条件的记录。
      void do_clean() {
	TimePoint now = std::chrono::steady_clock::now();
	// 与前台共用锁，使本轮采样和删除观察到同一组计数。
	DataGuard g(data_mtx);
	// 每轮先追加新采样，供后续轮次确定淘汰界限。
	clean_mark_points.emplace_back(MarkPoint(now, delta_counter));

	// 零表示还没有采样达到清理年龄。
	Counter earliest = 0;
	auto point = clean_mark_points.front();
	// 按时间弹出所有过期点，最后一个的累计成本作为界限。
	while (point.first <= now - clean_age) {
	  earliest = point.second;
	  clean_mark_points.pop_front();
	  // 正的清理年龄使本轮新点仍留在队中，可继续取队首。
	  point = clean_mark_points.front();
	}

	// 尚无过期采样时跳过整张表。
	if (earliest > 0) {
	  // 逐目标检查上次取参的快照，响应时间不参与比较。
	  for (auto i = server_map.begin();
	       i != server_map.end();
	       /* empty */) {
	    // 先保存下一位置，删除当前记录后仍可继续遍历。
	    auto i2 = i++;
	    // 全局成本若一直没增长，近期取参也可能与旧快照相等而被删除。
	    if (i2->second.get_last_delta() <= earliest) {
	      // 删除同时丢弃策略私有状态，下次访问重新建档。
	      server_map.erase(i2);
	    }
	  }
	}
      } // do_clean
    }; // class ServiceTracker
  }
}
