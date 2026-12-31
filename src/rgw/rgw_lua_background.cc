#include "driver/rados/rgw_sal_rados.h"
#include "rgw_lua_background.h"
#include "rgw_lua.h"
#include "rgw_lua_utils.h"
#include "rgw_perf_counters.h"
#include "include/ceph_assert.h"
#include <concepts>
#include <lua.hpp>

#define dout_subsys ceph_subsys_rgw

namespace rgw::lua {

// 仅允许共享表中两种数字类型参与加减，排除布尔值和字符串。
template <typename T>
concept background_numeric_value =
  std::same_as<T, double> ||
  std::same_as<T, long long int>;

// 把一次脚本加减合并为共享表上的一次持锁读改写。
int RGWTable::increment_by(lua_State* L) {
  // 从方法闭包取出共享表和它对应的互斥锁。
  const auto map = reinterpret_cast<BackgroundMap*>(lua_touserdata(L, lua_upvalueindex(FIRST_UPVAL)));
  auto& mtx = *reinterpret_cast<std::mutex*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));
  // 第三个捕获值决定是否反转步长符号。
  const auto decrement = lua_toboolean(L, lua_upvalueindex(THIRD_UPVAL));

  // 参数个数决定是否使用显式步长，第一个参数始终是键。
  const auto args = lua_gettop(L);
  const auto index = lua_checkstring_view(L, 1);

  // by default we increment by 1/-1
  // 缺省步长为一个单位，由方法名决定方向。
  const long long int default_inc = (decrement ? -1 : 1);
  BackgroundMapValue inc_by = default_inc;
  // 恰有两个参数才解析第二个参数，其他数量沿用默认步长。
  if (args == 2) {
    // 整数步长保持整数表示。
    if (lua_isinteger(L, 2)) {
      inc_by = lua_tointeger(L, 2)*default_inc;
    // 其他可转换为数字的值走浮点运算。
    } else if (lua_isnumber(L, 2)){
      inc_by = lua_tonumber(L, 2)*static_cast<double>(default_inc);
    } else {
      // 非数值步长在取得共享表互斥锁之前报错。
      return luaL_error(L, "can increment only by numeric values");
    }
  }

  // 查找与写回共用一次独占加锁，避免并发累加覆盖彼此的结果。
  std::unique_lock l(mtx);

  // 查找指定键，不隐式创建计数器。
  const auto it = find_string_map_entry(*map, index);
  // 缺失时直接结束，零表示没有脚本返回值。
  if (it == map->end()) {
    return 0;
  }

  // 直接引用容器中的值，使计算结果写回原条目。
  auto& value = it->second;
  // 同时访问原值和步长两个变体，按实际类型选择加法。
  const auto incremented = std::visit([&value]<typename ValueT, typename IncrementT>(
      const ValueT& current,
      const IncrementT& increment) {
    // 仅在两者都属于支持的数值类型时实例化加法表达式。
    if constexpr (background_numeric_value<ValueT> &&
                  background_numeric_value<IncrementT>) {
      // 任一操作数为浮点型时结果也按浮点型保存。
      value = current + increment;
      return true;
    }

    // 非数值原值保持不变，交给外层报告类型错误。
    return false;
  }, value, inc_by);

  // 更新成功后由局部锁析构释放互斥量。
  if (incremented) {
    return 0;
  }

  // 在抛出脚本错误前主动解锁，避免阻塞其他表访问。
  l.unlock();
  return luaL_error(L, "can increment only numeric values");
}

// 接收解释器分批导出的字节码，按回调顺序拼接。
static int bytecode_writer (lua_State *L, const void* p, size_t sz, void* ud) {
  // 用户数据借用本次编译专用的输出向量。
  std::vector<char>* buffer = static_cast<std::vector<char>*>(ud);
  const char* bytes = static_cast<const char*>(p);
  // 按字节长度追加，保留二进制内容中的零值。
  buffer->insert(buffer->end(), bytes, bytes + sz);
  // 返回零允许解释器继续导出下一段。
  return 0;
}


// 保存等待秒数和借用的运行环境，线程由 start 单独创建。
Background::Background(
    CephContext* _cct,
    rgw::sal::LuaManager* _lua_manager,
    int _execute_interval) :
    execute_interval(_execute_interval)
    , dp(_cct, dout_subsys, "lua background: ")
    , lua_manager(_lua_manager)
    , cct(_cct)
{}

// 请求停止并等待线程退出后再恢复可启动状态。
void Background::shutdown(){
  // 先设置退出标志，再通知两类等待者检查谓词。
  stopped = true;
  cond.notify_all();
  // 等待线程退出，循环可能在下一批出队前停止，汇合不保证队列已排空。
  if (runner.joinable()) {
    runner.join();
  }
  // 汇合后清除启动和停止标志，允许后续重新启动。
  started = false;
  stopped = false;
}

// 启动一个同时执行周期脚本和处理缓存通知的线程。
void Background::start() {
  // 已登记启动时跳过重复调用。
  if (started) {
    // start the thread only once
    return;
  }
  // 在创建线程前置位，线程入口借用当前对象。
  started = true;
  runner = std::thread(&Background::run, this);
}

// 暂停只与周期脚本的读取互斥，已开始的脚本执行和缓存刷新仍可继续。
void Background::pause() {
  {
    // 与读取函数共用暂停锁，等已进入临界区的读取结束。
    std::unique_lock cond_lock(pause_mutex);
    paused = true;
  }
  // 释放暂停锁后通知等待者，定时等待仍按自身谓词判断。
  cond.notify_all();
}

// 清除暂停标志并通知线程，管理器由独立接口替换。
void Background::resume(rgw::sal::Driver*) {
  paused = false;
  cond.notify_all();
}

// 入队方借此唤醒周期等待，通知本身不传递脚本内容。
void Background::awaken() {
  cond.notify_all();
}

// 读取全局后台脚本，暂停检查和存储访问处于同一临界区。
int Background::read_script() {
  // 持锁到读取返回，暂停调用需等待本次访问结束。
  std::unique_lock cond_lock(pause_mutex);
  // 暂停期间以稍后重试的状态跳过本轮读取。
  if (paused) {
    return -EAGAIN;
  }
  // 空租户让所有轮次读取同一个后台脚本对象。
  std::string tenant;
  // 同步取得源码供本轮直接执行，不走请求字节码缓存。
  return rgw::lua::read_script(&dp, lua_manager, tenant, null_yield, rgw::lua::context::background, rgw_script);
}

// 为周期执行或批量编译建立独立的受限解释器。
std::unique_ptr<lua_state_guard> Background::initialize_lguard_state() {
  // 分别从配置取单状态的字节预算和毫秒时限。
  auto lguard = std::make_unique<lua_state_guard>(
      cct->_conf->rgw_lua_max_memory_per_state,
      cct->_conf->rgw_lua_max_runtime_per_state, &dp);
  lua_State* L = lguard->get();
  // 创建失败时不再尝试向空状态注册库函数。
  if (!L) {
    ldpp_dout(&dp, 1) << "Failed to create state for Lua background thread"
                      << dendl;
    return nullptr;
  }
  try {
    // 先加载并裁剪标准库，随后才能访问包表。
    open_standard_libs(L);
    // 使用当前管理器提供的模块目录设置搜索路径。
    set_package_path(L, lua_manager->luarocks_path());
    create_debug_action(L, cct);
    // 将跨轮次保留的共享数据接入新解释器。
    create_background_metatable(L);
  // 注册过程抛出异常时由局部守卫回收已创建的状态。
  } catch (const std::runtime_error& e) {
    ldpp_dout(&dp, 1)
        << "Failed to create initial setup of Lua background thread. error "
        << e.what() << dendl;
    return nullptr;
  }
  // 将状态所有权转交给执行循环或本批编译调用。
  return lguard;
}

// 默认构造的变体持有空字符串，作为查询未命中的哨兵。
const BackgroundMapValue Background::empty_table_value;

// 持锁查找单个键，返回的引用不附带锁或副本。
const BackgroundMapValue& Background::get_table_value(const std::string& key) const {
  // 与共享表写入使用同一互斥量，保护本次查找。
  std::unique_lock cond_lock(table_mutex);
  const auto it = rgw_map.find(key);
  // 未命中时返回静态对象，不向表中插入新键。
  if (it == rgw_map.end()) {
    return empty_table_value;
  }
  // 引用指向容器内部，调用方不能依赖锁外并发删除后仍有效。
  return it->second;
}

//(1) Loads the script from the object if not paused
//(2) Executes the script
//(3) Sleep (configurable)
// 每轮先尝试运行后台脚本，再集中处理请求脚本缓存更新。
void Background::run() {
  ceph_pthread_setname("lua_background");
  const DoutPrefixProvider* const dpp = &dp;

  // 退出标志在轮次边界检查，不中断已进入的解释器调用。
  while (!stopped) {
    // 暂停时不创建本轮解释器。
    if (paused) {
      ldpp_dout(dpp, 10) << "Lua background thread paused" << dendl;
      // 条件等待释放等待锁，返回后重新持有它。
      std::unique_lock cond_lock(cond_mutex);
      // 只有恢复或停止才结束暂停等待，脚本入队不能单独解除暂停。
      cond.wait(cond_lock, [this]{return !paused || stopped;}); 
      // 停止优先于继续执行下一轮脚本。
      if (stopped) {
        ldpp_dout(dpp, 10) << "Lua background thread stopped" << dendl;
        return;
      }
      ldpp_dout(dpp, 10) << "Lua background thread resumed" << dendl;
    }
    // 每轮新建解释器，跨轮共享数据保存在宿主表中。
    std::unique_ptr<lua_state_guard> lguard = initialize_lguard_state();
    // 初始化失败直接退出，started 仍为真，需先 shutdown 才能重新启动。
    if (!lguard) {
      return;
    }
    // 无脚本或读取时遇到暂停都跳过执行，仍可处理队列。
    if (const auto rc = read_script();
        rc == -ENOENT || rc == -EAGAIN) {
      // either no script or paused, nothing to do
    // 其他读取错误仅记录，本轮不执行上次留下的源码。
    } else if (rc < 0) {
      ldpp_dout(dpp, 1) << "WARNING: failed to read background script. error " << rc << dendl;
    } else {
      // 仅在成功读到脚本后统计本次执行结果。
      auto failed = false;
      auto L = lguard->get();
      try {
        //execute the background lua script
        // 同步加载并运行源码，失败原因由栈顶提供。
        if (luaL_dostring(L, rgw_script.c_str()) != LUA_OK) {
          const std::string err(lua_tostring(L, -1));
          ldpp_dout(dpp, 1) << "Lua ERROR: " << err << dendl;
          // 标记本轮失败，仍继续处理缓存通知。
          failed = true;
        }
      // 将解释器异常与普通脚本错误汇入同一失败统计。
      } catch (const std::runtime_error& e) {
        ldpp_dout(dpp, 1) << "Lua ERROR: " << e.what() << dendl;
        failed = true;
      }
      // 计数器可用时只对实际尝试执行的脚本记一次结果。
      if (perfcounter) {
        perfcounter->inc((failed ? l_rgw_lua_script_fail : l_rgw_lua_script_ok), 1);
      }
    }
    // 在进入等待前消费已到达的更新通知。
    process_scripts();
    // 等待锁与缓存锁分离，休眠不会阻止请求读取缓存。
    std::unique_lock cond_lock(cond_mutex);
    // 等待秒数到期或停止、队列非空时返回，单独暂停通知不满足谓词。
    auto status = cond.wait_for(cond_lock, std::chrono::seconds(execute_interval), [this]{return stopped || !processing_q.empty();});
    if (status) {
      ldpp_dout(dpp, 20) << "Lua background thread awakened because data is available. " << dendl;
    } else {
      ldpp_dout(dpp, 20) << "Lua background thread awakened due to timeout. " << dendl;
    }
  }
  ldpp_dout(dpp, 10) << "Lua background thread stopped" << dendl;
}

// 在目标解释器中注册指向后台实例的全局共享表。
void Background::create_background_metatable(lua_State* L) {
  static const char* background_table_name = "RGW";
  // 同时捕获表和互斥量地址，解释器不接管两者的所有权。
  create_metatable<RGWTable>(L, "", background_table_name, true, &rgw_map, &table_mutex);
  // 回读全局变量并核对注册结果类型。
  lua_getglobal(L, background_table_name);
  ceph_assert(lua_istable(L, -1));
}

// 直接更换后续读取使用的管理器，不复制或释放旧对象。
void Background::set_manager(rgw::sal::LuaManager* _lua_manager) {
  lua_manager = _lua_manager;
}

// 生产者只提交脚本对象名，具体源码由后台重新读取。
void Background::process_script_add(std::string script_oid) {
  // 以独占指针暂管字符串，入队失败时由本作用域回收。
  auto script_ptr = make_unique<std::string>(std::move(script_oid));
  // 队列接收裸指针，只有推送成功才转移释放责任。
  if (processing_q.push(script_ptr.get())) {
    script_ptr.release();
  }
  // 无论入队是否成功都唤醒等待者，RADOS 对更新通知的应答不会等到缓存替换。
  awaken();
}

// 合并本次取出的通知，在缓存锁外读取和编译源码。
void Background::process_scripts() {
  // 记录已清理或发布的键，末尾只从本地集合移除。
  std::set<std::string> removed;
  // 同一对象在一批内无论通知多少次只重新读取一次。
  std::set<std::string> updated_scripts;

  // 逐个消费当前可取的指针，计数包含重复通知。
  const auto count = processing_q.consume_all([&](std::string* s) {
             // 恢复独占所有权，回调返回时销毁队列携带的字符串。
             std::unique_ptr<std::string> sptr(s);
             // 将对象名复制进集合，后续不再依赖队列节点。
             updated_scripts.insert(*sptr);
          });

  // 空批次无需分配额外的解释器。
  if (updated_scripts.empty()) {
    return;
  }
  ldpp_dout(&dp, 20) << "INFO: Num scripts to process: " << count << dendl;
  //updating = true;
  // 整批编译共用一个独立于周期脚本的状态。
  std::unique_ptr<lua_state_guard> lguard = initialize_lguard_state();
  // 创建失败时通知已经出队，此处没有重新入队。
  if (!lguard) {
    return;
  }
  std::string script;
  // 按去重后的对象名逐个刷新，单项失败不阻止其他项。
  for (const auto& key: updated_scripts) {
    // 按名称重读源码，通知不带版本快照，这次读取也不经过周期脚本的暂停锁。
    int r = lua_manager->get_script(&dp, null_yield, key, script);
    // 即使读取失败原因不是对象消失，也要清掉旧缓存。
    if (r < 0 && r != -ENOENT) {
      ldpp_dout(&dp, 10) << "ERROR: Failed to get script : " << key
                         << ". r = " << r << dendl;
      // Clear the cache
      removed.insert(key);
      // 独占缓存锁后删除旧值，等待已在复制该值的读者离开。
      std::unique_lock<std::shared_mutex> lock(updating_mutex);
      lua_bytecode_cache.erase(key);
      continue;
    }
    // 对象已删除时同步移除本地字节码。
    if (r == -ENOENT) {
      removed.insert(key);
      // 与缓存查询互斥，删除后新读者将看到未命中。
      std::unique_lock<std::shared_mutex> lock(updating_mutex);
      lua_bytecode_cache.erase(key);
      continue;
    }
    ldpp_dout(&dp, 20) << "INFO: processing script: " << key << dendl;
    auto L = lguard->get();
    // 为每个脚本分配独立输出，导出期间读者仍可访问旧缓存。
    auto buffer = std::make_unique<std::vector<char>>();
    try {
      // 仅编译源码，不在缓存更新线程执行请求脚本体。
      if (luaL_loadstring(L, script.c_str()) == LUA_OK) {
        // 通过写回调收集字节码，调用处未检查导出返回值。
        lua_dump(L, bytecode_writer, buffer.get(), 0);
        {
          // 发布时才独占缓存锁，读取存储和编译均在锁外完成。
          std::unique_lock<std::shared_mutex> lock(updating_mutex);
          // 将向量所有权移入缓存，替换同名旧版本。
          lua_bytecode_cache.insert_or_assign(key, std::move(buffer));
        }
        // 弹出已导出的函数，下一项继续使用该解释器。
        lua_pop(L, 1); 
        // 标记该键已处理，末尾清理的是本地待处理集合。
        removed.insert(key);
      } else {
        // 加载失败只记录错误，此路径未删除同名旧字节码。
        const std::string err(lua_tostring(L, -1));
        ldpp_dout(&dp, 1) << "Lua ERROR: failed to compile script : " << key
                          << ", error : " << err << dendl;
      }
    // 单项异常不终止遍历，也不自动重新提交该键。
    } catch (const std::runtime_error& e) {
      ldpp_dout(&dp, 1) << "Lua ERROR: failed to compile script : " << key
                        << ", error : " << e.what() << dendl;
    }
  }
  
  //updating = false;
  // 本地集合随函数结束销毁，剩余的失败项不会自动重试。
  for (const auto& key: removed) {
    updated_scripts.erase(key);
  }
}

// 请求线程在共享锁内复制字节码，返回后可独立使用。
int Background::get_script_bytecode(std::string script, std::vector<char>& lua_bytecode) {
  // 先清空输出，防止未命中时沿用上一次读取结果。
  lua_bytecode.clear();
  // 多个请求可同时复制，更新线程需等待复制结束才能替换或删除。
  std::shared_lock<std::shared_mutex> lock(updating_mutex);
  auto itr = lua_bytecode_cache.find(script);
  // 命中时复制向量内容，不把缓存内部指针交给调用者。
  if(itr != lua_bytecode_cache.end()) {
    lua_bytecode = *((itr->second).get());
    return 0;
  }

  ldpp_dout(&dp, 20) << "INFO: lua script bytecode not found : " << script << dendl;
  // 未命中交给存储管理器回退读取源码。
  return -ENOENT;
}

} //namespace rgw::lua
