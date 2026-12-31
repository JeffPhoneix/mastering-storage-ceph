// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLASSHANDLER_H
#define CEPH_CLASSHANDLER_H

#include <variant>

#include "include/types.h"
#include "include/common_fwd.h"
#include "common/ceph_mutex.h"
#include "objclass/objclass.h"

//forward declaration
// 管理进程内的对象类共享库，供请求预检和实际执行共用同一份注册表。
class ClassHandler
{
public:
  // 借用运行环境读取类目录、加载名单和默认授权名单。
  CephContext *cct;
  // 方法和过滤器通过所属类回到同一个注册表。
  struct ClassData;

  // 每个方法条目同时保存预检所需的访问声明和执行所需的回调。
  struct ClassMethod {
    // 保存类内唯一的方法名，注销时用它定位原条目。
    const std::string name;
    // 用回调类型区分直接传递缓冲链的接口与传递字节指针的接口。
    using func_t = std::variant<cls_method_cxx_call_t, cls_method_call_t>;
    // 执行时按注册时存入的类型选择参数和输出内存的交接方式。
    func_t func;
    // 读写位供请求分类和执行后核查，提升位供预检设置提升标志。
    int flags = 0;
    // 借用持有本条目的类，删除条目后方法句柄随即失效。
    ClassData *cls = nullptr;

    // 同步调用已注册的方法，返回值与写入输出缓冲链的字节分别交给上层。
    int exec(cls_method_context_t ctx,
	     ceph::bufferlist& indata,
	     ceph::bufferlist& outdata);
    // 由所属类删除本条目，调用后不能再访问这个方法对象。
    void unregister();

    // 返回注册时声明的标志，供执行方对照实际读写计数。
    int get_flags() {
      // 与类初始化共用注册表锁，锁的范围只覆盖取值。
      std::lock_guard l(cls->handler->mutex);
      return flags;
    }
    // 在方法表节点中一次绑定名称、回调、访问声明和所属类。
    ClassMethod(const char* name, func_t call, int flags, ClassData* cls)
      : name{name}, func{call}, flags{flags}, cls{cls}
    {}
  };

  // 记录按名称创建对象枚举过滤器所需的工厂。
  struct ClassFilter {
    // 反向指向持有过滤器表的类，供注销时定位。
    ClassData *cls = nullptr;
    // 类内查找和删除工厂时使用同一个名称。
    std::string name;
    // 保存构造函数指针，实际过滤器由使用方按需创建。
    cls_cxx_filter_factory_t fn = nullptr;

    // 从所属类移除工厂条目并使当前句柄失效。
    void unregister();
  };

  // 每个类名对应一个长期保留的节点，失败后仍可据此继续加载。
  struct ClassData {
    // 加载状态决定下次打开时从共享库还是从未满足的依赖开始。
    enum Status { 
      // 新建节点尚未尝试打开共享库。
      CLASS_UNKNOWN,
      // 上次打开共享库失败，下次允许重新尝试。
      CLASS_MISSING,         // missing
      // 本类已有库句柄，仍需递归打开部分依赖。
      CLASS_MISSING_DEPS,    // missing dependencies
      // 仅在初始化回调期间允许按此类名领取注册句柄。
      CLASS_INITIALIZING,    // calling init() right now
      // 加载流程已结束，具体方法是否存在还需查表。
      CLASS_OPEN,            // initialized, usable
    // 记录各次打开之间保留的加载进度。
    } status = CLASS_UNKNOWN;

    // 用请求或依赖声明中的类名拼出共享库文件名。
    std::string name;
    // 借用创建节点的管理器，以便查表时共用它的锁。
    ClassHandler *handler = nullptr;
    // 保存动态加载器返回的句柄，关闭管理器时成对释放。
    void *handle = nullptr;

    // 通用类读写授权要求命中默认名单，显式指定类和方法的授权可单独匹配。
    bool allowed = false;

    // 同一类的两种方法接口共享名称空间，重名注册保留首次绑定。
    std::map<std::string, ClassMethod> methods_map;
    // 过滤器单独按名称索引，重名注册会更新工厂。
    std::map<std::string, ClassFilter> filters_map;

    // 保存依赖类节点的地址，节点本身归管理器的类表所有。
    std::set<ClassData *> dependencies;         /* our dependencies */
    // 只保留尚未确认打开的依赖，递归成功后逐个移除。
    std::set<ClassData *> missing_dependencies; /* only missing dependencies */

    // 由已持锁的路径查找方法，缺失时返回空指针。
    ClassMethod *_get_method(const std::string& mname);

    // 登记使用连续字节缓冲区的回调，零标志会被拒绝。
    ClassMethod *register_method(const char *mname,
                                 int flags,
                                 cls_method_call_t func);
    // 登记接收输入和输出缓冲链的回调，返回表内方法句柄。
    ClassMethod *register_cxx_method(const char *mname,
                                     int flags,
                                     cls_method_cxx_call_t func);
    // 初始化锁保护下按名称移除方法，调用方须提供有效句柄。
    void unregister_method(ClassMethod *method);

    // 登记或替换过滤器工厂，返回类内条目的地址。
    ClassFilter *register_cxx_filter(const std::string &filter_name,
                                     cls_cxx_filter_factory_t fn);
    // 在初始化锁保护下删除指定过滤器的注册记录。
    void unregister_filter(ClassFilter *method);

    // 返回借用的方法指针，调用方使用期间须保持注册有效。
    ClassMethod *get_method(const std::string& mname) {
      // 与初始化写表互斥，查找结束即释放锁，执行回调时不持有它。
      std::lock_guard l(handler->mutex);
      // 复用不再加锁的查找路径，避免重入同一把锁。
      return _get_method(mname);
    }
    // 请求预检只取标志，方法缺失以负错误码表示。
    int get_method_flags(const std::string& mname);

    // 按类内名称借用过滤器工厂条目，未注册时返回空指针。
    ClassFilter *get_filter(const std::string &filter_name) {
      // 在初始化完成后读取工厂，避免看到尚未填完的条目。
      std::lock_guard l(handler->mutex);
      // 找不到时不创建空工厂，交给枚举请求处理未知过滤器。
      if (auto i = filters_map.find(filter_name); i == filters_map.end()) {
        return nullptr;
      } else {
        // 直接返回表内地址，锁释放后不会额外延长条目寿命。
        return &(i->second);
      }
    }
  };

private:
  // 类表拥有所有节点，插入新类不会移动已有依赖指向的节点。
  std::map<std::string, ClassData> classes;

  // 仅在创建条目且要求检查时核对加载名单。
  ClassData *_get_class(const std::string& cname, bool check_allowed);
  // 在持锁状态下打开共享库、补齐依赖并调用注册入口。
  int _load_class(ClassData *cls);

  // 按空白分词，完整类名或独立的星号均可命中。
  static bool in_class_list(const std::string& cname,
      const std::string& list);

  // 串行化类加载和注册表查找，初始化回调沿用外层持有的锁。
  ceph::mutex mutex = ceph::make_mutex("ClassHandler");

public:
  // 管理器借用上下文，调用方应让它覆盖管理器的使用期。
  explicit ClassHandler(CephContext *cct) : cct(cct) {}

  // 扫描配置目录预加载对象类，返回目录错误或最后一次打开的结果。
  int open_all_classes();
  // 按需打开对象类，成功时才通过输出参数交回表内节点。
  int open_class(const std::string& cname, ClassData **pcls);

  // 初始化函数通过正在加载的类名取得注册方法所需的句柄。
  ClassData *register_class(const char *cname);
  // 保留类注销接口，当前实现不释放库或删除类节点。
  void unregister_class(ClassData *cls);

  // 在外部停止使用注册表后卸载共享库并清空所有节点。
  void shutdown();

  // 让插件注册入口和请求处理路径取得同一管理器。
  static ClassHandler& get_instance();
};


#endif
