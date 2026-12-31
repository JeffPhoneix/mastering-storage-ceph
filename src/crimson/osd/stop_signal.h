/*
 * This file is open source software, licensed to you under the terms
 * of the Apache License, Version 2.0 (the "License").  See the NOTICE file
 * distributed with this work for additional information regarding copyright
 * ownership.  You may not use this file except in compliance with the License.
 *
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

/*
 * Copyright (C) 2020 Cloudius Systems, Ltd.
 */

#pragma once

#include <seastar/core/abort_source.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/signal.hh>

/// Seastar apps lib namespace

namespace seastar_apps_lib {


// 主程序用同一个停止状态驱动取消订阅和退出等待。
/// \brief Futurized SIGINT/SIGTERM signals handler class
///
/// Seastar-style helper class that allows easy waiting for SIGINT/SIGTERM signals
/// from your app.
///
/// Example:
/// \code
/// #include <seastar/apps/lib/stop_signal.hh>
/// ...
/// int main() {
/// ...
/// seastar::thread th([] {
///    seastar_apps_lib::stop_signal stop_signal;
///    <some code>
///    stop_signal.wait().get();  // this will wait till we receive SIGINT or SIGTERM signal
/// });
/// \endcode
class stop_signal {
    // 广播唤醒已经进入等待的主流程。
    seastar::condition_variable _cond;
    // 取消源保存停止状态，也供启动时传给其他组件。
    seastar::abort_source _abort_source;

private:
    // 两种进程信号汇入同一个停止入口。
    void on_signal() {
        // 首次信号已发出取消请求，后续信号无需重复通知。
        if (stopping()) {
            return;
        }
        // 先置取消状态，唤醒后等待谓词才能观察到停止。
        _abort_source.request_abort();
        // 通知所有已睡眠的等待者重新检查状态。
        _cond.broadcast();
    }
public:
    // 将交互中断和终止请求都交给当前实例。
    stop_signal() {
        seastar::handle_signal(SIGINT, [this] { on_signal(); });
        seastar::handle_signal(SIGTERM, [this] { on_signal(); });
    }
    // 析构时替换捕获本实例的两个回调，防止信号访问失效对象。
    ~stop_signal() {
        // There's no way to unregister a handler yet, so register a no-op handler instead.
        seastar::handle_signal(SIGINT, [] {});
        seastar::handle_signal(SIGTERM, [] {});
    }
    // 即使信号先于等待到达，已置位的谓词也能直接通过。
    seastar::future<> wait() {
        return _cond.wait([this] { return _abort_source.abort_requested(); });
    }
    // 只查询取消是否已请求，不代表各组件已经退出。
    bool stopping() const {
        return _abort_source.abort_requested();
    }
    // 返回同一取消源的引用，订阅者受当前实例寿命约束。
    auto& abort_source() {
        return _abort_source;
    }
};
}
