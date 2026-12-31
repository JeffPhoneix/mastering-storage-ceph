// 让包含 dlfcn.h 的代码复用 Ceph 的动态库接口，Windows 端用 LoadLibrary 加载并忽略加载模式。
// dlsym 返回的函数地址依赖模块仍在内存中，调用方用完符号后再以 dlclose 释放加载引用。
#include "../dlfcn_compat.h"
