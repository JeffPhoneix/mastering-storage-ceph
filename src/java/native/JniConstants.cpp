/*
 * Copyright (C) 2010 The Android Open Source Project
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "JniConstants.h"
#include "ScopedLocalRef.h"

#include <stdlib.h>

// 保存带作用域编号的 IPv6 地址工厂所属类。
jclass JniConstants::inet6AddressClass;
// IPv4 转换通过这个全局引用调用静态工厂。
jclass JniConstants::inetAddressClass;
// 初始化时也保留套接字地址类，当前 OSD 查询只返回 IP 地址。
jclass JniConstants::inetSocketAddressClass;
// 缓存字符串类，目录枚举仍在调用时自行查类。
jclass JniConstants::stringClass;

// 按虚拟机内部类名查找类并返回可跨本次 JNI 调用使用的引用。
static jclass findClass(JNIEnv* env, const char* name) {
    // 接管 FindClass 的局部引用，正常退出时由析构函数删除。
    ScopedLocalRef<jclass> localClass(env, env->FindClass(name));
    // 借用局部句柄创建独立的全局引用，供后续线程用各自的环境访问。
    jclass result = reinterpret_cast<jclass>(env->NewGlobalRef(localClass.get()));
    // 这里统一检查全局引用，失败会终止进程，调用方没有重试机会。
    if (result == NULL) {
        fprintf(stderr, "failed to find class '%s'", name);
        abort();
    }
    // 局部引用的销毁不影响返回给缓存的全局引用。
    return result;
}

// 由 CephMount 的本地初始化入口调用，重复执行会覆盖原有全局引用。
void JniConstants::init(JNIEnv* env) {
    // 两种地址工厂的签名不同，分别缓存其所属类。
    inet6AddressClass = findClass(env, "java/net/Inet6Address");
    inetAddressClass = findClass(env, "java/net/InetAddress");
    // 即使本次挂载不查询地址或字符串，也会预先查找这两个类。
    inetSocketAddressClass = findClass(env, "java/net/InetSocketAddress");
    stringClass = findClass(env, "java/lang/String");
}
