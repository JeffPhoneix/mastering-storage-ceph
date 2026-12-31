// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
#ifndef _CEPH_UUID_FMT_H
#define _CEPH_UUID_FMT_H

#include "uuid.h"

#include <fmt/core.h> // for FMT_VERSION
#if FMT_VERSION >= 90000
#include <fmt/ostream.h>
#endif

// fmt 9 及以上显式转用 uuid_d 的流输出，让 CyanStore 写入的 fsid 可由 parse 读回。
#if FMT_VERSION >= 90000
template <> struct fmt::formatter<uuid_d> : fmt::ostream_formatter {};
#endif

#endif
