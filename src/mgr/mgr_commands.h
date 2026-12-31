// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "mon/MonCommand.h"
#include <vector>

// DaemonServer 按前缀查这张静态表做鉴权，MgrStandby 通告可用时在副本中追加 Python 命令。
extern const std::vector<MonCommand> mgr_commands;
