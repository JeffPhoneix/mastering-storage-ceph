// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include "common/prime.h"

//This is not a performance implementation
//This is a function that will return true if the int n is a prime number and false if not.
// 对监视器传入的候选值试除，是否允许强制采用由上层决定。
bool is_prime(int n) {
    // 素数必须大于一，避免空循环把更小的值判为素数。
    if (n <= 1) return false;
    // 合数至少有一个因子不超过平方根，等号用于覆盖完全平方数。
    for (int i = 2; i*i <= n; ++i) {
        // 找到任一非平凡因子即可停止试除。
        if (n % i == 0) {
          return false;
        }
    }
    // 所有候选因子都未整除时才接受。
    return true;
}