#pragma once
#include "common/dout.h"
#include "rgw_common.h"
#include <iterator>
#include <string>
#include <string_view>
#include <set>
#include <unordered_map>
#include <variant>
#include <shared_mutex>
#include <boost/lockfree/queue.hpp>
#include "rgw_lua_utils.h"
#include "rgw_realm_reloader.h"

namespace rgw::lua {

//Interval between each execution of the script is set to 5 seconds
// 默认等待五秒，队列有更新时可以提前结束等待。
constexpr const int INIT_EXECUTE_INTERVAL = 5;

//Writeable meta table named RGW with mutex protection
// 共享值保留数字的整数或浮点类型，布尔值不参与累加。
using BackgroundMapValue = std::variant<std::string, long long int, double, bool>;
// 字符串键对应一份进程内数据，由后台实例持有。
using BackgroundMap  = std::unordered_map<std::string, BackgroundMapValue>;

// 向不同解释器暴露同一张共享表，并为数值提供加减操作。
struct RGWTable : EmptyMetaTable {

  // 保留加法入口，脚本不能用普通字段覆盖。
  static constexpr std::string_view INCREMENT = "increment";
  // 减法入口复用同一个回调，靠闭包标记改变步长符号。
  static constexpr std::string_view DECREMENT = "decrement";

  // 在一次持锁期间读取并更新已有数值键，无返回值。
  static int increment_by(lua_State* L);

  // 根据索引返回保留方法的闭包或共享表中的单个值。
  static int IndexClosure(lua_State* L) {
    // 首个捕获值是表名，后两个依次借用容器和配套互斥锁。
    std::ignore = table_name_upvalue(L);
    const auto map = reinterpret_cast<BackgroundMap*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));
    auto& mtx = *reinterpret_cast<std::mutex*>(lua_touserdata(L, lua_upvalueindex(THIRD_UPVAL)));
    // 第二个栈参数是脚本请求的键。
    const auto index = lua_checkstring_view(L, 2);
    // 忽略大小写匹配方法名，普通键仍按容器规则查找。
    const auto is_increment = boost::iequals(index, INCREMENT);

    // Lua table fields are matched case-insensitively:
    // 保留名优先于数据查找，取方法本身不会更改表。
    if (is_increment || boost::iequals(index, DECREMENT)) {
      // 将容器和锁地址转交给稍后真正执行加减的闭包。
      lua_pushlightuserdata(L, map);
      lua_pushlightuserdata(L, &mtx);
      // 第三个捕获值为真表示减法。
      lua_pushboolean(L, !is_increment /*decrement*/);
      // 将三个捕获值绑定到同一回调并作为函数返回。
      lua_pushcclosure(L, increment_by, THREE_UPVALS);
      return ONE_RETURNVAL;
    }

    // 与写入和加减共用表锁，覆盖查找和压入返回值的过程。
    std::lock_guard l(mtx);

    // 只查找已有项，读取不会插入缺省值。
    const auto it = find_string_map_entry(*map, index);
    // 缺失键以单个空值返回。
    if (it == map->end()) {
      lua_pushnil(L);
      return ONE_RETURNVAL;
    }

    // 根据实际保存的类型压栈，脚本取得独立的标量值。
    push_lua_value(L, it->second);
    return ONE_RETURNVAL;
  }

  // 长度闭包不捕获表名，因此容器和锁分别从前两个位置取出。
  static int LenClosure(lua_State* L) {
    const auto map = reinterpret_cast<BackgroundMap*>(lua_touserdata(L, lua_upvalueindex(FIRST_UPVAL)));
    auto& mtx = *reinterpret_cast<std::mutex*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));

    // 与增删互斥，读取本次调用时的条目数。
    std::lock_guard l(mtx);

    // 长度仅统计数据键，不计入两个保留方法。
    lua_pushinteger(L, map->size());

    return ONE_RETURNVAL;
  }

  // 将脚本赋值转换为删除或插入更新，先验证再修改共享数据。
  static int NewIndexClosure(lua_State* L) {
    // 保存限定表名，用于定位当前解释器的遍历位置。
    const auto name = table_name_upvalue(L);
    // 写入和读取捕获同一容器及互斥锁。
    const auto map = reinterpret_cast<BackgroundMap*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));
    auto& mtx = *reinterpret_cast<std::mutex*>(lua_touserdata(L, lua_upvalueindex(THIRD_UPVAL)));
    // 第二个参数为键，第三个参数决定删除还是写值。
    const auto index = lua_checkstring_view(L, 2);
    
    // Lua table fields are matched case-insensitively:
    // 禁止对保留方法名进行赋值或删除。
    if (boost::iequals(index, INCREMENT) || boost::iequals(index, DECREMENT)) {
      return luaL_error(L, "increment/decrement are reserved function names for RGW");
    }

    // 空值按删除解释，不进入类型和容量校验。
    if (lua_isnil(L, 3)) {
      // 在同一临界区查找并删除，避免其他写入使位置失效。
      std::unique_lock l(mtx);

      // In Lua, "t[index] = nil" removes the entry at "t[index]".
      // 不存在的键无需修改，删除可重复调用。
      if (const auto it = find_string_map_entry(*map, index); it != map->end()) {
        // 将删除返回的后继位置交给当前解释器的迭代器修正逻辑。
        update_erased_iterator<BackgroundMap>(L, name, it, map->erase(it));
      }

      return NO_RETURNVAL;
    }

    // 按有效载荷字节数核算单项大小，不包含容器管理开销。
    std::size_t value_size = 0;
    // 在锁外构造值副本，避免保存依赖解释器栈的视图。
    BackgroundMapValue value;
    // 根据第三个参数的实际类型选择存储表示。
    const int value_type = lua_type(L, 3);

    switch (value_type) {
      // 布尔值单独保存，按本机布尔类型大小计费。
      case LUA_TBOOLEAN:
        value = static_cast<bool>(lua_toboolean(L, 3));
        value_size = sizeof(bool);
        break;
      case LUA_TNUMBER:
         // 整数走独立分支，避免先转换为浮点数损失精度。
         if (lua_isinteger(L, 3)) {
          value = lua_tointeger(L, 3);
          value_size = sizeof(long long int);
          break;
         }

         // 非整数数字按双精度值保存并统计字节。
         value = lua_tonumber(L, 3);
         value_size = sizeof(double);
         break;
      case LUA_TSTRING:
      {
        // 取得带长度的字符串视图，复制后可脱离脚本栈。
        const auto text = lua_checkstring_view(L, 3);
        value = std::string { text };
        // 文本按字节数计入上限。
        value_size = std::size(text);
        break;
      }
      // 表和函数等不能作为共享标量保存。
      default:
        return luaL_error(L, "unsupported value type for RGW table");
    }

    // 键与值合计恰好等于上限时仍可写入。
    if (MAX_LUA_VALUE_SIZE < std::size(index) + value_size) {
      return luaL_error(L, "Lua maximum size of entry limit exceeded");
    }

    // Lock only for shared-map inspection and mutation, after Lua value validation.
    // 在同一把锁内检查容量并写入，防止并发新增同时占用最后一个名额。
    std::unique_lock l(mtx);
    // 已有键允许在满表时覆盖，只有新增才受条目数限制。
    if (const auto existing = find_string_map_entry(*map, index);
        existing == map->end() && MAX_LUA_KEY_ENTRIES <= std::size(*map)) {
      // 先释放互斥锁，再进入不会正常返回的脚本错误路径。
      l.unlock();
      return luaL_error(L, "Lua max number of entries limit exceeded");
    }

    // 键复制到容器，值从局部变量移入共享表。
    map->insert_or_assign(std::string { index }, std::move(value));

    return NO_RETURNVAL;
  }

  // 遍历入口虽捕获表锁，Pairs 只把表名和容器传给下一项回调，遍历期间没有锁保护。
  static int PairsClosure(lua_State* L) {
    return Pairs<BackgroundMap>(L);
  }
};

// 后台线程同时负责周期脚本和请求脚本的字节码更新。
class Background : public RGWRealmReloader::Pauser {
public:
  // 缺失键返回静态默认值的引用。
  static const BackgroundMapValue empty_table_value;

private:
  // 各解释器共享的数据独立于每轮重建的虚拟机。
  BackgroundMap rgw_map;
  // 关停时请求循环退出，线程汇合后重置。
  bool stopped = false;
  // 标记已发起启动，抑制重复创建线程。
  bool started = false;
  // 重载期间暂停读取，恢复通知使等待线程重新检查条件。
  bool paused = false;
  // 两轮执行之间的最长定时等待秒数。
  int execute_interval;
  // 后台任务使用自己的日志前缀，无需借用请求状态。
  const DoutPrefix dp;
  // 借用当前脚本管理器，重载时可重新指定。
  rgw::sal::LuaManager* lua_manager; 
  // 从进程上下文取得每轮虚拟机资源限额。
  CephContext* const cct;
  // 运行周期循环的线程，由显式关停负责汇合。
  std::thread runner;
  // 保护共享表的单项读取、修改和长度查询。
  mutable std::mutex table_mutex;
  // 供条件变量等待时释放和重取，独立于脚本读取锁。
  std::mutex cond_mutex;
  // 将暂停设置与后台源码读取串行化。
  std::mutex pause_mutex;
  // 暂停等待与周期间隔等待使用不同的唤醒谓词。
  std::condition_variable cond;

  // 以脚本对象名为键独占保存字节码，读者复制内容。
  std::map<std::string, std::unique_ptr<std::vector<char>>> lua_bytecode_cache; // script-name -> bytecode
//  bool updating = false;
  // 更新缓存用独占锁，请求复制缓存用共享锁。
  std::shared_mutex updating_mutex;
  // 队列预分配十六个节点，成功入队的字符串指针由消费者接管。
  boost::lockfree::queue<std::string*> processing_q{16};

  // 循环执行后台脚本并消费待编译对象名。
  void run();

  // 保存本轮从空租户读取的后台源码。
  std::string rgw_script;
  // 暂停时返回可重试错误，不读取管理器。
  int read_script();
  // 初始化受限解释器和共享表，失败返回空指针。
  std::unique_ptr<lua_state_guard> initialize_lguard_state();

  // 批量合并重复通知并刷新缓存。
  void process_scripts();
  // 仅通知条件变量，能否结束等待取决于谓词。
  void awaken();

 public:
  // 借用上下文和脚本管理器，构造时不启动线程。
  Background(CephContext* _cct,
             rgw::sal::LuaManager* _lua_manager,
             int _execute_interval = INIT_EXECUTE_INTERVAL);

  // 默认析构不负责汇合线程，销毁前应先关停。
  ~Background() override = default;
  // 发起后台循环，已启动时直接返回。
  void start();
  // 发出停止通知并等待线程退出。
  void shutdown();
  // 把同一份共享数据注册为指定解释器的全局表。
  void create_background_metatable(lua_State* L);
  // 返回借用引用，函数返回后表锁已释放。
  const BackgroundMapValue& get_table_value(const std::string& key) const;
  // 宿主直接写入共享表，不经过脚本赋值的容量校验。
  template<typename T>
  void put_table_value(const std::string& key, T value) {
    // 与脚本侧单键操作共用互斥锁。
    std::unique_lock cond_lock(table_mutex);
    // 对已有键替换值，对缺失键创建条目。
    rgw_map[key] = value;
  }

  // update the manager after 
  // 替换借用指针，调用方需协调旧管理器的生命周期。
  void set_manager(rgw::sal::LuaManager* _lua_manager);
  // 请求暂停读取脚本，不等待当前脚本执行完成。
  void pause() override;
  // Does not actually use `Driver` argument.
  // 恢复后台循环，驱动参数不用于更新管理器。
  void resume(rgw::sal::Driver*) override;

  // for lua bytecode caching
  // 提交待刷新对象名，返回时字节码可能尚未生成。
  void process_script_add(std::string script);
  // 将命中的字节码复制给调用者，未命中时清空输出并返回不存在。
  int get_script_bytecode(std::string key, std::vector<char>& lua_bytecode);
};

} //namespace rgw::lua
