// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <csignal>

// 为进程安装致命信号入口，各分片共享同一套信号处置。
class FatalSignal {
public:
  // 构造时注册处理函数，离开构造对象的作用域不会撤销注册。
  FatalSignal();

private:
  // 按系统信号回调签名接收现场，并选出负责终止的线程。
  static void signal_entry(int signum, siginfo_t* siginfo, void* p);
  static void signaled(int signum, const siginfo_t& siginfo);

  // 展开信号列表，逐个安装相同的入口。
  template <int... SigNums>
  void install_oneshot_signals_handler();

  // 按信号编号选择是否请求备用栈。
  template <int SigNum>
  void install_oneshot_signal_handler();
};
