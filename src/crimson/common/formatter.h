// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <seastar/core/lowres_clock.hh>

#include "common/ceph_time.h"

namespace std {

// 让流式输出接受低分辨率系统时钟的时间点，返回同一条流以便继续写入。
ostream& operator<<(ostream& out,
                    const seastar::lowres_system_clock::time_point& t);

}
