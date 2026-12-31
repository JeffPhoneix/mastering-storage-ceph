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

#ifndef SCOPED_LOCAL_REF_H_included
#define SCOPED_LOCAL_REF_H_included

#include "jni.h"

#include <stddef.h>

// A smart pointer that deletes a JNI local reference when it goes out of scope.
// 在创建引用的线程内独占一个 JNI 局部句柄，作用域不能超出其局部引用帧。
template<typename T>
class ScopedLocalRef {
public:
    // 直接接管传入句柄，允许查类或分配数组失败时传入空值。
    ScopedLocalRef(JNIEnv* env, T localRef) : mEnv(env), mLocalRef(localRef) {
    }

    // 正常返回和提前返回都经由同一个清理入口。
    ~ScopedLocalRef() {
        reset();
    }

    // 用新句柄替换旧句柄，省略参数时清空持有的引用。
    void reset(T ptr = NULL) {
        // 同一个句柄再次传入时不能先删后存，否则留下的句柄已失效。
        if (ptr != mLocalRef) {
            // 初始为空或已转交给调用方时没有引用需要删除。
            if (mLocalRef != NULL) {
                // 只删除当前局部引用，其他引用仍可保持 Java 对象存活。
                mEnv->DeleteLocalRef(mLocalRef);
            }
            // 旧引用处理完毕后才接管新值。
            mLocalRef = ptr;
        }
    }

    // 把局部引用交给调用方，调用方仍须遵守原线程和引用帧的限制。
    T release() __attribute__((warn_unused_result)) {
        T localRef = mLocalRef;
        // 清空成员使析构跳过该句柄，返回值由接收者管理。
        mLocalRef = NULL;
        return localRef;
    }

    // 只借用句柄，调用者不能自行删除仍由本对象管理的引用。
    T get() const {
        return mLocalRef;
    }

private:
    // 借用所属线程的 JNI 环境，供销毁局部引用时使用。
    JNIEnv* mEnv;
    // 空值表示当前无需执行 DeleteLocalRef。
    T mLocalRef;

    // Disallow copy and assignment.
    // 禁止复制构造，避免两个析构函数删除同一个句柄。
    ScopedLocalRef(const ScopedLocalRef&);
    // 禁止赋值绕过旧句柄的清理和新句柄的所有权转交。
    void operator=(const ScopedLocalRef&);
};

#endif  // SCOPED_LOCAL_REF_H_included
