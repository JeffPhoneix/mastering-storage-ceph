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

#ifndef JNI_CONSTANTS_H_included
#define JNI_CONSTANTS_H_included

#include <jni.h>

/**
 * A cache to avoid calling FindClass at runtime.
 *
 * Class lookup is relatively expensive (2.5us on passion-eng at the time of writing), so we do
 * all such lookups eagerly at VM startup. This means that code that never uses, say,
 * java.util.zip.Deflater still has to pay for the lookup, but it means that on a device the cost
 * is definitely paid during boot and amortized. A central cache also removes the temptation to
 * dynamically call FindClass rather than add a small cache to each file that needs one. Another
 * cost is that each class cached here requires a global reference, though in practice we save
 * enough by not having a global reference for each file that uses a class such as java.lang.String
 * which is used in several files.
 *
 * FindClass is still called in a couple of situations: when throwing exceptions, and in some of
 * the serialization code. The former is clearly not a performance case, and we're currently
 * assuming that neither is the latter.
 *
 * TODO: similar arguments hold for field and method IDs; we should cache them centrally too.
 */
// 这些类引用由所有挂载实例共享，使用前须完成本地库初始化。
struct JniConstants {
    // 用加载线程的 JNI 环境建立全局引用，调用者负责安排初始化时机。
    static void init(JNIEnv* env);

    // 对应接收十六字节地址和作用域编号的 IPv6 工厂。
    static jclass inet6AddressClass;
    // 对应接收四字节地址的 InetAddress 工厂。
    static jclass inetAddressClass;
    // 保留包含端口的套接字地址类型，区别于单独的 IP 地址。
    static jclass inetSocketAddressClass;
    // 保存 java.lang.String 的类句柄，引用本身不含字符串数据。
    static jclass stringClass;
};

// 将 Java 方法名、描述符与按命名约定拼出的本地函数地址组成注册项。
#define NATIVE_METHOD(className, functionName, signature) \
    { #functionName, signature, reinterpret_cast<void*>(className ## _ ## functionName) }

#endif  // JNI_CONSTANTS_H_included
