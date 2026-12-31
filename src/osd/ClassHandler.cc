// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/types.h"
#include "ClassHandler.h"
#include "common/errno.h"
#include "common/ceph_context.h"
#include "include/dlfcn_compat.h"

#include <sys/types.h>
#include <dirent.h>

#include <map>
#include <string_view>

#if defined(__FreeBSD__)
#include <sys/param.h>
#endif

#include "common/config.h"
#include "common/debug.h"

#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix *_dout


#define CLS_PREFIX "libcls_"
#define CLS_SUFFIX SHARED_LIB_SUFFIX

using std::map;
using std::set;
using std::string;

using ceph::bufferlist;


// 按需打开请求指定的类，只有加载完成后才交出类节点。
int ClassHandler::open_class(const string& cname, ClassData **pcls)
{
  // 从查表到初始化完成一直持锁，其他请求不能取到注册了一半的方法表。
  std::lock_guard lock(mutex);
  // 直接请求新类时检查加载名单，已有节点由查表路径复用。
  ClassData *cls = _get_class(cname, true);
  // 未获准创建节点时返回权限错误，保持调用方的输出指针不变。
  if (!cls)
    return -EPERM;
  // 已打开的类可直接复用，之前失败的类按保留的状态续载。
  if (cls->status != ClassData::CLASS_OPEN) {
    // 持锁递归加载，插件注册期间也沿用这把锁。
    int r = _load_class(cls);
    // 将本类或依赖的加载错误交回调用方，作用域退出时自动解锁。
    if (r)
      return r;
  }
  // 返回类表中的借用地址，管理器关闭时失效。
  *pcls = cls;
  return 0;
}

// 启动预加载逐个走按名打开路径，单个类的加载锁不覆盖整个目录扫描。
int ClassHandler::open_all_classes()
{
  ldout(cct, 10) << __func__ << dendl;
  // 从配置目录发现候选库，目录打不开时直接返回系统错误。
  DIR *dir = ::opendir(cct->_conf->osd_class_dir.c_str());
  if (!dir)
    return -errno;

  // 扫描目录与按名打开必须使用相同的库名前缀和平台后缀。
  constexpr std::string_view prefix{CLS_PREFIX};
  constexpr std::string_view suffix{CLS_SUFFIX};
  struct dirent *pde = nullptr;
  // 没有候选库时返回零，之后每次打开都会覆盖上一次结果。
  int r = 0;
  // 每轮在下一次读取目录前用完当前目录项的文件名视图。
  while ((pde = ::readdir(dir))) {
    std::string_view name{pde->d_name};
    // 前后缀之间必须留下非空类名，带额外版本尾缀的文件也会被跳过。
    if (name.size() <= prefix.size() + suffix.size() ||
        !name.starts_with(prefix) || !name.ends_with(suffix)) {
      continue;
    }
    // 去掉库名包装，只把中间部分作为注册表的键。
    name.remove_prefix(prefix.size());
    name.remove_suffix(suffix.size());
    std::string cname{name};
    ldout(cct, 10) << __func__ << " found " << cname << dendl;
    ClassData *cls;
    // skip classes that aren't in 'osd class load list'
    // 通过同一入口复用已经作为依赖打开的类。
    r = open_class(cname, &cls);
    // 权限错误允许继续扫描，其余负值立即终止，已打开的类仍保留。
    if (r < 0 && r != -EPERM) {
      break;
    }
  }
  // 正常结束和提前退出都要释放目录句柄。
  closedir(dir);
  // 若最后一次打开被拒绝且此后没有候选库，仍会返回该权限错误。
  return r;
}

// 关闭时依赖外部停止并发访问，本函数没有取得注册表锁。
void ClassHandler::shutdown()
{
  // 逐项检查持有的库句柄，依赖未满足的类也可能已经打开库。
  for (auto& cls : classes) {
    // 跳过从未成功打开的节点，避免向加载器传入空句柄。
    if (cls.second.handle) {
      // 释放本次打开持有的库引用，此后不能再依赖其中的回调地址。
      dlclose(cls.second.handle);
    }
  }
  // 一并销毁方法表、过滤器表和依赖记录，所有借用的节点指针失效。
  classes.clear();
}

/*
 * Check if @cname is in the whitespace delimited list @list, or the @list
 * contains the wildcard "*".
 *
 * This is expensive but doesn't consume memory for an index, and is performed
 * only once when a class is loaded.
 */
// 用同一种匹配规则分别判定可加载类和默认授权类。
bool ClassHandler::in_class_list(const std::string& cname,
    const std::string& list)
{
  // 流迭代器按空白拆分名单，逗号不会被当作分隔符。
  std::istringstream ss(list);
  std::istream_iterator<std::string> begin{ss};
  std::istream_iterator<std::string> end{};

  // 星号必须独占一个词，类名中的部分通配形式不会展开。
  const std::vector<std::string> targets{cname, "*"};

  // 找到任一目标就停止扫描，空名单会直接到达末尾。
  auto it = std::find_first_of(begin, end,
      targets.begin(), targets.end());

  // 只有在耗尽输入前命中才算允许。
  return it != end;
}

// 在管理器锁内复用或创建节点，加载资格只在首次建表时检查。
ClassHandler::ClassData *ClassHandler::_get_class(const string& cname,
    bool check_allowed)
{
  ClassData *cls;
  // 先按完整类名查表，让依赖和直接请求指向相同节点。
  map<string, ClassData>::iterator iter = classes.find(cname);

  // 命中时不会重新核对加载名单，即使节点最初由依赖路径创建。
  if (iter != classes.end()) {
    cls = &iter->second;
  } else {
    // 直接打开的陌生类必须命中加载名单，依赖和注册路径可跳过此检查。
    if (check_allowed && !in_class_list(cname, cct->_conf->osd_class_load_list)) {
      ldout(cct, 0) << "_get_class not permitted to load " << cname << dendl;
      // 拒绝时不插入占位节点，后续查找仍会走首次检查。
      return NULL;
    }
    // 原地创建初始状态的节点，递归插入其他类时其地址保持稳定。
    cls = &classes[cname];
    ldout(cct, 10) << "_get_class adding new class name " << cname << " " << cls << dendl;
    // 记录加载文件名所需的类名及后续查表使用的管理器。
    cls->name = cname;
    cls->handler = this;
    // 单独缓存默认授权结果，允许加载并不自动授予客户端调用权限。
    cls->allowed = in_class_list(cname, cct->_conf->osd_class_default_list);
  }
  return cls;
}

// 根据上次进度加载共享库，先满足依赖再向插件开放注册窗口。
int ClassHandler::_load_class(ClassData *cls)
{
  // already open
  // 多个类可共享依赖，先前已完成初始化的节点无需再执行回调。
  if (cls->status == ClassData::CLASS_OPEN)
    return 0;

  // 只有首次加载和上次未能打开库时才重新构造路径并打开文件。
  if (cls->status == ClassData::CLASS_UNKNOWN ||
      cls->status == ClassData::CLASS_MISSING) {
    char fname[PATH_MAX];
    // 按配置目录和类名组成平台对应的共享库路径。
    snprintf(fname, sizeof(fname), "%s/" CLS_PREFIX "%s" CLS_SUFFIX,
	     cct->_conf->osd_class_dir.c_str(),
	     cls->name.c_str());
    ldout(cct, 10) << "_load_class " << cls->name << " from " << fname << dendl;

    // 要求加载器立即解析符号，成功的句柄会保留到管理器关闭。
    cls->handle = dlopen(fname, RTLD_NOW);
    // 打开失败后再检查文件状态，以区分路径访问失败与库加载失败。
    if (!cls->handle) {
      struct stat st;
      // 查询同一路径，保留文件系统能够提供的具体错误。
      int r = ::stat(fname, &st);
      // 无法取得文件状态时先保存负错误码，避免后续日志改变它。
      if (r < 0) {
        r = -errno;
	ldout(cct, 0) << __func__ << " could not stat class " << fname
		      << ": " << cpp_strerror(r) << dendl;
      } else {
	ldout(cct, 0) << "_load_class could not open class " << fname
		      << " (dlopen failed): " << dlerror() << dendl;
	// 文件可访问但动态加载失败，统一向上层报告输入输出错误。
	r = -EIO;
      }
      // 两类失败都允许下次打开时重试，不进入依赖解析。
      cls->status = ClassData::CLASS_MISSING;
      return r;
    }

    cls_deps_t *(*cls_deps)();
    // 查询可选的依赖入口，未导出时直接进入后续初始化阶段。
    cls_deps = (cls_deps_t *(*)())dlsym(cls->handle, "class_deps");
    // 只有导出了入口才调用插件获取依赖数组。
    if (cls_deps) {
      cls_deps_t *deps = cls_deps();
      // 允许入口返回空指针，否则按数组顺序收集依赖。
      while (deps) {
	// 名称为空指针的记录是数组终止标记。
	if (!deps->name)
	  break;
	// 依赖由已加载的库声明，创建依赖节点时跳过加载名单检查。
	ClassData *cls_dep = _get_class(deps->name, false);
	// 以节点地址去重，已打开的依赖也保留在完整集合里。
	cls->dependencies.insert(cls_dep);
	// 只有尚未打开的节点需要在下一阶段递归处理。
	if (cls_dep->status != ClassData::CLASS_OPEN)
	  cls->missing_dependencies.insert(cls_dep);
	// 前进到下一条声明，重复项不会增加待加载节点数。
	deps++;
      }
    }
  }

  // resolve dependencies
  // 依赖失败后的重试从剩余集合开始，复用本类已有的库句柄。
  set<ClassData*>::iterator p = cls->missing_dependencies.begin();
  // 每轮只在递归成功后移除当前依赖。
  while (p != cls->missing_dependencies.end()) {
    ClassData *dc = *p;
    // 父类此时尚未标为初始化中，这条递归路径没有检测依赖环。
    int r = _load_class(dc);
    // 失败时保留当前项和后续项，向上逐层传递原始错误。
    if (r < 0) {
      // 标记为缺少依赖，使下次打开跳过本类的动态加载步骤。
      cls->status = ClassData::CLASS_MISSING_DEPS;
      return r;
    }

    ldout(cct, 10) << "_load_class " << cls->name << " satisfied dependency " << dc->name << dendl;
    // 先让迭代器指向下一项，再删除刚满足的依赖。
    cls->missing_dependencies.erase(p++);
  }

  // initialize
  // 依赖全部就绪后才查找插件的初始化入口。
  void (*cls_init)() = (void (*)())dlsym(cls->handle, "__cls_init");
  // 初始化符号可缺省，缺少它也会走到打开完成状态。
  if (cls_init) {
    // 先切换状态，让回调中的同名注册能取得本类句柄。
    cls->status = ClassData::CLASS_INITIALIZING;
    // 同步执行插件注册代码，入口没有返回值可报告注册失败。
    cls_init();
  }

  ldout(cct, 10) << "_load_class " << cls->name << " success" << dendl;
  // 标记加载流程完成，后续请求仍需单独核对方法是否存在。
  cls->status = ClassData::CLASS_OPEN;
  return 0;
}



// 只允许正在执行初始化回调的类按名领取注册句柄。
ClassHandler::ClassData *ClassHandler::register_class(const char *cname)
{
  // 注册沿用打开类时取得的锁，不能在回调中再次加锁。
  ceph_assert(ceph_mutex_is_locked(mutex));

  // 按插件声明的名称查找或创建节点，不重复执行加载准入判断。
  ClassData *cls = _get_class(cname, false);
  ldout(cct, 10) << "register_class " << cname << " status " << cls->status << dendl;

  // 名称不符时新建节点仍处于未知状态，无法用它登记方法。
  if (cls->status != ClassData::CLASS_INITIALIZING) {
    ldout(cct, 0) << "class " << cname << " isn't loaded; is the class registering under the wrong name?" << dendl;
    return NULL;
  }
  // 交给插件的是类表节点地址，所有权仍在管理器。
  return cls;
}

// 类注销入口目前为空，实际卸载集中在管理器关闭时进行。
void ClassHandler::unregister_class(ClassHandler::ClassData *cls)
{
  /* FIXME: do we really need this one? */
}

// 在初始化回调中绑定采用字节指针接口的方法。
ClassHandler::ClassMethod *ClassHandler::ClassData::register_method(const char *mname,
                                                                    int flags,
								    cls_method_call_t func)
{
  /* no need for locking, called under the class_init mutex */
  // 此处拒绝零标志，外层注册接口还会检查是否至少声明一种读写权限。
  if (!flags) {
    lderr(handler->cct) << "register_method " << name << "." << mname
			<< " flags " << flags << " " << (void*)func
			<< " FAILED -- flags must be non-zero" << dendl;
    return NULL;
  }
  ldout(handler->cct, 10) << "register_method " << name << "." << mname << " flags " << flags << " " << (void*)func << dendl;
  // 仅在方法名首次出现时构造节点，重名时返回原有回调和标志。
  [[maybe_unused]] auto [method, added] = methods_map.try_emplace(mname, mname, func, flags, this);
  return &method->second;
}

// 把采用缓冲链接口的回调登记到同一张方法表。
ClassHandler::ClassMethod *ClassHandler::ClassData::register_cxx_method(const char *mname,
                                                                        int flags,
									cls_method_cxx_call_t func)
{
  /* no need for locking, called under the class_init mutex */
  ldout(handler->cct, 10) << "register_cxx_method " << name << "." << mname << " flags " << flags << " " << (void*)func << dendl;
  // 沿用传入的标志，若同名方法已存在则保留先注册的版本。
  [[maybe_unused]] auto [method, added] = methods_map.try_emplace(mname, mname, func, flags, this);
  return &method->second;
}

// 在类初始化期间登记供对象枚举使用的过滤器工厂。
ClassHandler::ClassFilter *ClassHandler::ClassData::register_cxx_filter(
    const std::string &filter_name,
    cls_cxx_filter_factory_t fn)
{
  // 取出或创建同名条目，重复登记会覆盖原工厂。
  ClassFilter &filter = filters_map[filter_name];
  // 同时记下构造入口、注销键和持有条目的类。
  filter.fn = fn;
  filter.name = filter_name;
  filter.cls = this;
  // 返回表内地址供插件保存为过滤器句柄。
  return &filter;
}

// 在调用方已持有注册表锁时按名称查找方法。
ClassHandler::ClassMethod *ClassHandler::ClassData::_get_method(
    const std::string& mname)
{
  // 命中时借用原条目，供预检读标志或执行方取回调。
  if (auto iter = methods_map.find(mname); iter != methods_map.end()) {
    return &(iter->second);
  } else {
    // 缺失时不插入默认方法，由上层按所在阶段转换错误。
    return nullptr;
  }
}

// 为请求预检取得方法声明的访问模式。
int ClassHandler::ClassData::get_method_flags(const std::string& mname)
{
  // 查找和复制标志都在同一临界区内，避免解锁后再解引用条目。
  std::lock_guard l(handler->mutex);
  // 直接调用内部查找函数，避免再次取得管理器锁。
  ClassMethod *method = _get_method(mname);
  // 用负值区分未注册的方法和实际注册的标志值。
  if (!method)
    return -ENOENT;
  // 返回标志副本，调用方无需保留方法指针。
  return method->flags;
}

// 在初始化锁保护下按句柄中的名字删除方法。
void ClassHandler::ClassData::unregister_method(ClassHandler::ClassMethod *method)
{
  /* no need for locking, called under the class_init mutex */
   // 查找前句柄必须仍有效，因为查表依赖其中保存的名字。
   map<string, ClassMethod>::iterator iter = methods_map.find(method->name);
   // 本类没有对应名字时保持方法表不变。
   if (iter == methods_map.end())
     return;
   // 删除节点会同时使指向该方法的借用句柄失效。
   methods_map.erase(iter);
}

// 由方法句柄找到拥有它的类并删除自身。
void ClassHandler::ClassMethod::unregister()
{
  // 删除后不能继续读取当前对象的字段。
  cls->unregister_method(this);
}

// 在初始化锁保护下从所属类移除过滤器工厂。
void ClassHandler::ClassData::unregister_filter(ClassHandler::ClassFilter *filter)
{
  /* no need for locking, called under the class_init mutex */
   // 用仍有效的过滤器句柄取得类内索引键。
   map<string, ClassFilter>::iterator iter = filters_map.find(filter->name);
   // 没有对应条目时直接结束，不创建新条目。
   if (iter == filters_map.end())
     return;
   // 擦除工厂记录后原注册句柄失效。
   filters_map.erase(iter);
}

// 将工厂注销交给持有注册表节点的类。
void ClassHandler::ClassFilter::unregister()
{
  // 此次调用可销毁当前条目，返回后不再使用它。
  cls->unregister_filter(this);
}

// 按注册的回调类型同步调用对象类方法，把状态和输出数据分开交回。
int ClassHandler::ClassMethod::exec(cls_method_context_t ctx, bufferlist& indata, bufferlist& outdata)
{
  int ret = 0;
  // 访问实际保存的函数指针类型，避免在两种调用约定间强制转换。
  std::visit([&](auto method) {
    using method_t = decltype(method);
    // 编译期选择缓冲链接口，方法可以直接向调用方的输出链编码。
    if constexpr (std::is_same_v<method_t, cls_method_cxx_call_t>) {
      // C++ call version
      // 原样透传请求上下文，方法可通过它在同一请求内发起子操作。
      ret = method(ctx, &indata, &outdata);
    // 字节指针接口通过两个输出参数交回地址和字节数。
    } else if constexpr (std::is_same_v<method_t, cls_method_call_t>) {
      // C version
      // 预置空输出，使未提供数据的回调无需分配缓冲区。
      char *out = nullptr;
      int olen = 0;
      // 将输入整理成连续内存，二进制参数的边界由显式长度确定。
      ret = method(ctx, indata.c_str(), indata.length(), &out, &olen);
      // 是否接管输出只看指针，即使方法返回负值也要处理已分配的内存。
      if (out) {
        // assume *out was allocated via cls_alloc (which calls malloc!)
	// 接管与释放函数匹配的内存，后续由缓冲区引用管理其寿命。
	ceph::buffer::ptr bp = ceph::buffer::claim_malloc(olen, out);
        // 追加缓冲区引用，让返回数据在局部指针析构后仍然有效。
        outdata.push_back(bp);
      }
    } else {
      // 若将来加入未适配的回调类型，在实例化时拒绝编译。
      static_assert(std::is_same_v<method_t, void>);
    }
  }, func);
  // 保留方法返回值，外层还会检查读写声明并决定如何回复。
  return ret;
}

// 按构建方式选择上下文，用函数内静态实例共享类注册表。
ClassHandler& ClassHandler::get_instance()
{
#ifdef WITH_CRIMSON
  // the context is being used solely for:
  //   1. random number generation (cls_gen_random_bytes)
  //   2. accessing the configuration
  //   3. logging
  static CephContext cct;
  static ClassHandler single(&cct);
#else
  static ClassHandler single(g_ceph_context);
#endif // WITH_CRIMSON
  // 后续调用复用同一管理器，注册与查找可见相同的类节点。
  return single;
}
