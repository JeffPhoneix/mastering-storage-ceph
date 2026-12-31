// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#ifdef _WIN32
#include "include/compat.h" // for cpu_set_t
#endif

#include <sched.h>
#include <cstddef> // for size_t
#include <set>
#include <string>

// 将十进制单号和闭区间写入位图，非空升序列表的最后一项决定扫描上界。
// 空串只清位图，调用者应预置上界，解析失败时也不能沿用部分结果。
int parse_cpu_set_list(const char *s,
		       size_t *cpu_set_size,
		       cpu_set_t *cpu_set);
// 按编号扫描到给定上界之前，把相邻置位合成闭区间。
std::string cpu_set_to_str_list(size_t cpu_set_size,
				const cpu_set_t *cpu_set);
// 将扫描范围内的置位展开为独立的有序编号集合。
std::set<int> cpu_set_to_set(size_t cpu_set_size,
			     const cpu_set_t *cpu_set);

// 从节点的 cpulist 取得位图和编号上界，打开、读取或解析失败均返回负错误码。
int get_numa_node_cpu_set(int node,
			  size_t *cpu_set_size,
			  cpu_set_t *cpu_set);

// 对进程内线程逐个设置亲和性，内核按字节解释长度，出错时已生效的设置保留。
int set_cpu_affinity_all_threads(size_t cpu_set_size,
				 cpu_set_t *cpu_set);
