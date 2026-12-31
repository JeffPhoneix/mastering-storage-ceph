// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Mgr.h"

#include "osd/OSDMap.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/version.h"
#include "crush/CrushWrapper.h"
#include "include/stringify.h"

#include "PyOSDMap.h"
#include "PyFormatter.h"
#include "Gil.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mgr

using std::map;
using std::set;
using std::string;
using std::vector;

// Python 完整地图对象包装从集群状态复制或本地推演得到的快照。
typedef struct {
  PyObject_HEAD
  // 包装对象接管堆上地图，最终由对应的释放函数删除。
  OSDMap *osdmap;
} BasePyOSDMap;

// Python 增量对象累积一轮放置方案的修改。
typedef struct {
  PyObject_HEAD
  // 持有待应用的原生增量，供多次计算继续追加修改。
  OSDMap::Incremental *inc;
} BasePyOSDMapIncremental;

// 拓扑包装对象可独立于原地图的 Python 包装存活。
typedef struct {
  PyObject_HEAD
  // 与源地图共享 CRUSH 对象，最后一份共享引用释放后才销毁。
  std::shared_ptr<CrushWrapper> crush;
} BasePyCRUSH;

// ----------

// 返回所持快照的版本，调用期间不向集群刷新地图。
static PyObject *osdmap_get_epoch(BasePyOSDMap *self, PyObject *obj)
{
  return PyLong_FromLong(self->osdmap->get_epoch());
}

// 读取快照中的 CRUSH 版本，和完整地图的版本分开查询。
static PyObject *osdmap_get_crush_version(BasePyOSDMap* self, PyObject *obj)
{
  return PyLong_FromLong(self->osdmap->get_crush_version());
}

// 将完整快照转换成 Python 可遍历的结构。
static PyObject *osdmap_dump(BasePyOSDMap* self, PyObject *obj)
{
  PyFormatter f;
  // 让原生地图按自身字段布局填充格式化器。
  self->osdmap->dump(&f, g_ceph_context);
  return f.get();
}

// 为当前快照分配一个可反复写入的候选增量。
static PyObject *osdmap_new_incremental(BasePyOSDMap *self, PyObject *obj)
{
  OSDMap::Incremental *inc = new OSDMap::Incremental;

  // 继承集群标识，把目标版本定为基图的下一版。
  inc->fsid = self->osdmap->get_fsid();
  inc->epoch = self->osdmap->get_epoch() + 1;
  // always include latest crush map here... this is okay since we never
  // actually use this map in the real world (and even if we did it would
  // be a no-op).
  // 预先编码完整拓扑，使兼容权重集调整能直接从增量解码。
  self->osdmap->crush->encode(inc->crush, CEPH_FEATURES_ALL);
  dout(10) << __func__ << " " << inc << dendl;

  // 由 Python 增量包装接管刚分配的对象。
  return construct_with_capsule("mgr_module", "OSDMapIncremental",
                                (void*)(inc));
}

// 在独立副本上应用计划供模块评估，源快照保持不变。
static PyObject *osdmap_apply_incremental(BasePyOSDMap *self,
    BasePyOSDMapIncremental *incobj)
{
  // 先校验增量包装类型，错误时直接返回空指针。
  if (!PyObject_TypeCheck(incobj, &BasePyOSDMapIncrementalType)) {
    derr << "Wrong type in osdmap_apply_incremental!" << dendl;
    return nullptr;
  }

  bufferlist bl;
  // 先序列化基图，再从同一缓冲区还原出独立地图。
  self->osdmap->encode(bl, CEPH_FEATURES_ALL|CEPH_FEATURE_RESERVED);
  OSDMap *next = new OSDMap;
  // 以基图内容初始化下一版，避免就地改变原包装指向的数据。
  next->decode(bl);
  // 此处只调用本地增量应用接口，未检查其返回码也未提交监视器命令。
  next->apply_incremental(*(incobj->inc));
  dout(10) << __func__ << " map " << self->osdmap << " inc " << incobj->inc
	   << " next " << next << dendl;

  // 新包装拥有推演结果，调用者可继续与原图比较。
  return construct_with_capsule("mgr_module", "OSDMap", (void*)next);
}

// 将共享指针的地址交给构造函数，在返回前复制共享引用。
static PyObject *osdmap_get_crush(BasePyOSDMap* self, PyObject *obj)
{
  return construct_with_capsule("mgr_module", "CRUSHMap",
      (void*)(&(self->osdmap->crush)));
}

// 按规则中的 TAKE 起点反查使用该起点的存储池。
static PyObject *osdmap_get_pools_by_take(BasePyOSDMap* self, PyObject *args)
{
  int take;
  // 解析整数节点编号，参数错误沿 Python 异常路径返回。
  if (!PyArg_ParseTuple(args, "i:get_pools_by_take",
			&take)) {
    return nullptr;
  }

  PyFormatter f;
  f.open_array_section("pools");
  // 遍历当前快照的所有池，各自查询所用的 CRUSH 规则。
  for (auto& p : self->osdmap->get_pools()) {
    // 规则含指定起点时输出池编号，多个池可共享同一规则。
    if (self->osdmap->crush->rule_has_take(p.second.crush_rule, take)) {
      f.dump_int("pool", p.first);
    }
  }
  f.close_section();
  return f.get();
}

// 计算候选 PG 重映射并写入传入的增量，实际下发由均衡器执行计划时完成。
static PyObject *osdmap_calc_pg_upmaps(BasePyOSDMap* self, PyObject *args)
{
  PyObject *pool_list;
  BasePyOSDMapIncremental *incobj;
  int max_deviation = 0;
  int max_iterations = 0;
  // 依次取得增量、允许的 PG 数偏差、迭代上限和池名列表。
  if (!PyArg_ParseTuple(args, "OiiO:calc_pg_upmaps",
			&incobj, &max_deviation,
			&max_iterations, &pool_list)) {
    return nullptr;
  }
  // 池过滤条件必须是原生列表，空列表允许底层遍历所有池。
  if (!PyList_CheckExact(pool_list)) {
    derr << __func__ << " pool_list not a list" << dendl;
    return nullptr;
  }
  set<int64_t> pools;
  // 先将每个池名解析为当前快照中的编号，再开始计算。
  for (auto i = 0; i < PyList_Size(pool_list); ++i) {
    PyObject *pool_name = PyList_GET_ITEM(pool_list, i);
    // 遇到非字符串就退出，不使用已经收集的部分池集合。
    if (!PyUnicode_Check(pool_name)) {
      derr << __func__ << " " << pool_name << " not a string" << dendl;
      return nullptr;
    }
    // 池名按当前版本解析，后续算法只使用编号。
    auto pool_id = self->osdmap->lookup_pg_pool_name(
      PyUnicode_AsUTF8(pool_name));
    // 负编号表示池不存在，本轮不会调用重映射算法。
    if (pool_id < 0) {
      derr << __func__ << " pool '" << PyUnicode_AsUTF8(pool_name)
           << "' does not exist" << dendl;
      return nullptr;
    }
    // 集合去重，避免重复名称改变计算范围。
    pools.insert(pool_id);
  }

  dout(10) << __func__ << " osdmap " << self->osdmap << " inc " << incobj->inc
	   << " max_deviation " << max_deviation
	   << " max_iterations " << max_iterations
	   << " pools " << pools
	   << dendl;
  // 参数已转为原生数据，耗时搜索期间释放解释器锁。
  PyThreadState *tstate = PyEval_SaveThread();
  // 计算结果写入调用者持有的增量，偏差以 PG 数量为单位。
  int r = self->osdmap->calc_pg_upmaps(g_ceph_context,
				 max_deviation,
				 max_iterations,
				 pools,
				 incobj->inc);
  // 恢复调用线程状态后才可构造 Python 返回对象。
  PyEval_RestoreThread(tstate);
  dout(10) << __func__ << " r = " << r << dendl;
  // 返回算法计算的变更数，供均衡器扣减本轮预算。
  return PyLong_FromLong(r);
}

// 为指定池计算主副本位置调整，候选结果写入同一增量。
static PyObject *osdmap_balance_primaries(BasePyOSDMap* self, PyObject *args)
{
  int pool_id;
  BasePyOSDMapIncremental *incobj;
  // 调用方需传入池编号和有效的增量包装对象。
  if (!PyArg_ParseTuple(args, "iO:balance_primaries",
                        &pool_id, &incobj)) {
    return nullptr;
  }
  // 先在基图确认池仍然存在，缺失时跳过整轮计算。
  auto check_pool = self->osdmap->get_pg_pool(pool_id);
  if (!check_pool) {
    derr << __func__ << " pool '" << pool_id
         << "' does not exist" << dendl;
    return nullptr;
  }
  dout(10) << __func__ << " osdmap " << self->osdmap
           << " pool_id " << pool_id
           << " inc " << incobj->inc
           << dendl;
  // 复制和计算都在释放解释器锁后进行。
  PyThreadState *tstate = PyEval_SaveThread();
  OSDMap tmp_osd_map;
  // 从基图建立工作副本，供算法评估主副本调整效果。
  tmp_osd_map.deepish_copy_from(*(self->osdmap));
  // 底层在工作图上评估主副本调整，非副本池会返回负的参数错误码。
  int r = self->osdmap->balance_primaries(g_ceph_context,
                                 pool_id,
                                 incobj->inc,
				 tmp_osd_map);
  // 返回 Python 前重新绑定原调用线程状态。
  PyEval_RestoreThread(tstate);
  dout(10) << __func__ << " r = " << r << dendl;
  return PyLong_FromLong(r);
}

// 计算一个池中所有 PG 的目标 OSD 列表。
static PyObject *osdmap_map_pool_pgs_up(BasePyOSDMap* self, PyObject *args)
{
  int poolid;
  // 以整数池编号定位本次批量查询范围。
  if (!PyArg_ParseTuple(args, "i:map_pool_pgs_up",
			&poolid)) {
    return nullptr;
  }
  auto pi = self->osdmap->get_pg_pool(poolid);
  // 池不存在就无法确定 PG 个数。
  if (!pi)
    return nullptr;
  map<pg_t,vector<int>> pm;
  // 从零开始按当前 pg_num 枚举池内的 PG 序号。
  for (unsigned ps = 0; ps < pi->get_pg_num(); ++ps) {
    pg_t pgid(ps, poolid);
    // 只请求目标集合，主副本编号和实际服务集合的输出均省略。
    self->osdmap->pg_to_up_acting_osds(pgid, &pm[pgid], nullptr, nullptr, nullptr);
  }
  PyFormatter f;
  // 将每个 PG 的文本标识用作结果键。
  for (auto p : pm) {
    string pg = stringify(p.first);
    f.open_array_section(pg.c_str());
    // 按原映射顺序输出设备编号，保留各副本的位置关系。
    for (auto o : p.second) {
      f.dump_int("osd", o);
    }
    f.close_section();
  }
  return f.get();
}

// 从内部传入的胶囊取得完整地图的所有权。
static int
BasePyOSDMap_init(BasePyOSDMap *self, PyObject *args, PyObject *kwds)
{
    PyObject *osdmap_capsule = nullptr;
    static const char *kwlist[] = {"osdmap_capsule", NULL};

    // 位置参数与命名参数都可提供胶囊，解析失败返回初始化错误。
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "O",
				     const_cast<char**>(kwlist),
				     &osdmap_capsule)) {
      return -1;
    }
    // 非胶囊对象通过类型异常告知 Python 调用者。
    if (!PyObject_TypeCheck(osdmap_capsule, &PyCapsule_Type)) {
      PyErr_Format(PyExc_TypeError,
		   "Expected a PyCapsule_Type, not %s",
		   Py_TYPE(osdmap_capsule)->tp_name);
      return -1;
    }

    // 无名胶囊只传递地址，原生对象类型由构造调用方保证。
    self->osdmap = (OSDMap*)PyCapsule_GetPointer(
        osdmap_capsule, nullptr);
    ceph_assert(self->osdmap);

    return 0;
}


// 先销毁本地地图，再释放 Python 包装所占内存。
static void
BasePyOSDMap_dealloc(BasePyOSDMap *self)
{
  // 仅对已接管的地图执行删除，空指针走未初始化分支。
  if (self->osdmap) {
    delete self->osdmap;
    self->osdmap = nullptr;
  } else {
    derr << "Destroying improperly initialized BasePyOSDMap " << self << dendl;
  }
  // 即使初始化不完整也通过实际类型释放包装。
  Py_TYPE(self)->tp_free(self);
}

// 同时查询单个 PG 的目标布局与实际服务布局。
static PyObject *osdmap_pg_to_up_acting_osds(BasePyOSDMap *self, PyObject *args)
{
  int pool_id = 0;
  int ps = 0;
  // Python 参数顺序为池编号在前、池内序号在后。
  if (!PyArg_ParseTuple(args, "ii:pg_to_up_acting_osds",
			&pool_id, &ps)) {
    return nullptr;
  }

  std::vector<int> up;
  int up_primary;
  std::vector<int> acting;
  int acting_primary;
  // 原生 PG 标识的构造顺序与传入参数相反。
  pg_t pg_id(ps, pool_id);
  // 一次映射同时取得两组设备及各自的主设备编号。
  self->osdmap->pg_to_up_acting_osds(pg_id,
      &up, &up_primary,
      &acting, &acting_primary);

  // (Ab)use PyFormatter as a convenient way to generate a dict
  PyFormatter f;
  // 单独输出主设备，调用方无需从数组位置推断。
  f.dump_int("up_primary", up_primary);
  f.dump_int("acting_primary", acting_primary);
  f.open_array_section("up");
  // 目标集合按放置顺序逐项写入。
  for (const auto &i : up) {
    f.dump_int("osd", i);
  }
  f.close_section();
  f.open_array_section("acting");
  // 实际服务集合单独输出，迁移期间可与目标集合不同。
  for (const auto &i : acting) {
    f.dump_int("osd", i);
  }
  f.close_section();

  return f.get();
}

// 查询池的原始空间与逻辑空间用量之比。
static PyObject *osdmap_pool_raw_used_rate(BasePyOSDMap *self, PyObject *args)
{
  int pool_id = 0;
  // 先解析池编号，格式错误时保留参数解析异常。
  if (!PyArg_ParseTuple(args, "i:pool_raw_used_rate",
			&pool_id)) {
    return nullptr;
  }

  // 未知池没有可供计算的副本或纠删码参数。
  if (!self->osdmap->have_pg_pool(pool_id)) {
    return nullptr;
  }

  // 由地图按池策略计算倍率，返回浮点比值。
  float rate = self->osdmap->pool_raw_used_rate(pool_id);

  return PyFloat_FromDouble(rate);
}

// 按调用者给出的版本、集群标识和设备数量构造本地简图。
static PyObject *osdmap_build_simple(PyObject *cls, PyObject *args, PyObject *kwargs)
{
  static const char *kwlist[] = {"epoch", "uuid", "num_osd", nullptr};
  int epoch = 1;
  char* uuid_str = nullptr;
  int num_osd = -1;
  // UUID 参数允许传入空值，另外两个参数按整数解析。
  if (!PyArg_ParseTupleAndKeywords(args, kwargs, "izi",
				   const_cast<char**>(kwlist),
				   &epoch, &uuid_str, &num_osd)) {
    Py_RETURN_NONE;
  }
  uuid_d uuid;
  // 显式提供标识时必须能解析为 UUID。
  if (uuid_str) {
    if (!uuid.parse(uuid_str)) {
      // 非法标识设置值异常并提前返回，跳过建图。
      PyErr_Format(PyExc_ValueError, "bad uuid %s", uuid_str);
      Py_RETURN_NONE;
    }
  } else {
    // 未指定标识时为这张新图生成随机标识。
    uuid.generate_random();
  }

  // 构建原生地图期间让出解释器锁。
  auto osdmap = without_gil([&] {
    OSDMap* osdmap = new OSDMap();
    // negative osd is allowed, in that case i just count all osds in ceph.conf
    // 负设备数由底层按配置统计，非负值使用指定数量。
    osdmap->build_simple(g_ceph_context, epoch, uuid, num_osd);
    return osdmap;
  });
  // 恢复解释器锁后把堆上新图交给 Python 包装托管。
  return construct_with_capsule("mgr_module", "OSDMap", reinterpret_cast<void*>(osdmap));
}

// 将完整地图的查询和推演入口绑定到 Python 基类方法。
PyMethodDef BasePyOSDMap_methods[] = {
  {"_get_epoch", (PyCFunction)osdmap_get_epoch, METH_NOARGS, "Get OSDMap epoch"},
  {"_get_crush_version", (PyCFunction)osdmap_get_crush_version, METH_NOARGS,
    "Get CRUSH version"},
  {"_dump", (PyCFunction)osdmap_dump, METH_NOARGS, "Dump OSDMap::Incremental"},
  {"_new_incremental", (PyCFunction)osdmap_new_incremental, METH_NOARGS,
   "Create OSDMap::Incremental"},
  {"_apply_incremental", (PyCFunction)osdmap_apply_incremental, METH_O,
   "Apply OSDMap::Incremental and return the resulting OSDMap"},
  {"_get_crush", (PyCFunction)osdmap_get_crush, METH_NOARGS, "Get CrushWrapper"},
  {"_get_pools_by_take", (PyCFunction)osdmap_get_pools_by_take, METH_VARARGS,
   "Get pools that have CRUSH rules that TAKE the given root"},
  {"_calc_pg_upmaps", (PyCFunction)osdmap_calc_pg_upmaps, METH_VARARGS,
   "Calculate new pg-upmap values"},
  {"_balance_primaries", (PyCFunction)osdmap_balance_primaries, METH_VARARGS,
   "Calculate new pg-upmap-primary values"},
  {"_map_pool_pgs_up", (PyCFunction)osdmap_map_pool_pgs_up, METH_VARARGS,
   "Calculate up set mappings for all PGs in a pool"},
  {"_pg_to_up_acting_osds", (PyCFunction)osdmap_pg_to_up_acting_osds, METH_VARARGS,
    "Calculate up+acting OSDs for a PG ID"},
  {"_pool_raw_used_rate", (PyCFunction)osdmap_pool_raw_used_rate, METH_VARARGS,
   "Get raw space to logical space ratio"},
  {"_build_simple", (PyCFunction)osdmap_build_simple, METH_VARARGS | METH_CLASS,
   "Create a simple OSDMap"},
  {NULL, NULL, 0, NULL}
};

// 声明可被 mgr_module 继承的地图类型，关联构造、查询和释放入口。
PyTypeObject BasePyOSDMapType = {
  PyVarObject_HEAD_INIT(NULL, 0)
  "ceph_module.BasePyOSDMap", /* tp_name */
  sizeof(BasePyOSDMap),     /* tp_basicsize */
  0,                         /* tp_itemsize */
  (destructor)BasePyOSDMap_dealloc,      /* tp_dealloc */
  0,                         /* tp_print */
  0,                         /* tp_getattr */
  0,                         /* tp_setattr */
  0,                         /* tp_compare */
  0,                         /* tp_repr */
  0,                         /* tp_as_number */
  0,                         /* tp_as_sequence */
  0,                         /* tp_as_mapping */
  0,                         /* tp_hash */
  0,                         /* tp_call */
  0,                         /* tp_str */
  0,                         /* tp_getattro */
  0,                         /* tp_setattro */
  0,                         /* tp_as_buffer */
  Py_TPFLAGS_DEFAULT | Py_TPFLAGS_BASETYPE,        /* tp_flags */
  "Ceph OSDMap",             /* tp_doc */
  0,                         /* tp_traverse */
  0,                         /* tp_clear */
  0,                         /* tp_richcompare */
  0,                         /* tp_weaklistoffset */
  0,                         /* tp_iter */
  0,                         /* tp_iternext */
  BasePyOSDMap_methods,     /* tp_methods */
  0,                         /* tp_members */
  0,                         /* tp_getset */
  0,                         /* tp_base */
  0,                         /* tp_dict */
  0,                         /* tp_descr_get */
  0,                         /* tp_descr_set */
  0,                         /* tp_dictoffset */
  (initproc)BasePyOSDMap_init,                         /* tp_init */
  0,                         /* tp_alloc */
  0,     /* tp_new */
};

// ----------


// 从内部胶囊接收候选增量，供后续权重和映射操作共享。
static int
BasePyOSDMapIncremental_init(BasePyOSDMapIncremental *self,
    PyObject *args, PyObject *kwds)
{
    PyObject *inc_capsule = nullptr;
    static const char *kwlist[] = {"inc_capsule", NULL};

    // 构造协议要求单个胶囊参数，解析失败会直接中止。
    if (! PyArg_ParseTupleAndKeywords(args, kwds, "O",
                                      const_cast<char**>(kwlist),
                                      &inc_capsule)) {
      ceph_abort();
      return -1;
    }
    // 取原生指针前断言参数确为胶囊。
    ceph_assert(PyObject_TypeCheck(inc_capsule, &PyCapsule_Type));

    // 接管由基图创建的增量，胶囊自身不负责删除它。
    self->inc = (OSDMap::Incremental*)PyCapsule_GetPointer(
        inc_capsule, nullptr);
    ceph_assert(self->inc);

    return 0;
}

// 增量包装销毁时释放尚存的候选修改。
static void
BasePyOSDMapIncremental_dealloc(BasePyOSDMapIncremental *self)
{
  // 已取得原生增量才执行删除，避免解引用未初始化对象。
  if (self->inc) {
    delete self->inc;
    self->inc = nullptr;
  } else {
    derr << "Destroying improperly initialized BasePyOSDMap " << self << dendl;
  }
  // 最后交由 Python 类型的分配器释放包装内存。
  Py_TYPE(self)->tp_free(self);
}

// 返回计划所针对的下一版图号，不能用它判断线上进度。
static PyObject *osdmap_inc_get_epoch(BasePyOSDMapIncremental *self,
    PyObject *obj)
{
  return PyLong_FromLong(self->inc->epoch);
}

// 导出候选修改，均衡器据此组织后续监视器命令。
static PyObject *osdmap_inc_dump(BasePyOSDMapIncremental *self,
    PyObject *obj)
{
  PyFormatter f;
  // 让增量本身输出新增和移除的各类映射。
  self->inc->dump(&f);
  return f.get();
}

// 将 Python 权重字典解析成整数编号与浮点权重的临时映射。
static int get_int_float_map(PyObject *obj, map<int,double> *out)
{
  // 取得所有键值对的列表引用，迭代期间由列表维持元素存活。
  PyObject *ls = PyDict_Items(obj);
  // 逐项验证结构和类型，首个错误就终止转换。
  for (int j = 0; j < PyList_Size(ls); ++j) {
    PyObject *pair = PyList_GET_ITEM(ls, j);
    // 非元组无法按键值对解析，先释放列表再报错。
    if (!PyTuple_Check(pair)) {
      derr << __func__ << " item " << j << " not a tuple" << dendl;
      Py_DECREF(ls);
      return -1;
    }
    int k;
    double v;
    // 每项必须能解析为一个整数和一个双精度数。
    if (!PyArg_ParseTuple(pair, "id:pair", &k, &v)) {
      derr << __func__ << " item " << j << " not a size 2 tuple" << dendl;
      // 转换失败也释放临时列表，调用者不会应用部分结果。
      Py_DECREF(ls);
      return -1;
    }
    // 先写入临时映射，完整解析成功后调用方才改动增量。
    (*out)[k] = v;
  }

  // 所有数值已经复制，归还列表及其持有的元素引用。
  Py_DECREF(ls);
  return 0;
}

// 将设备的相对权重写入待应用的地图增量。
static PyObject *osdmap_inc_set_osd_reweights(BasePyOSDMapIncremental *self,
    PyObject *weightobj)
{
  map<int,double> wm;
  // 转换失败时保留增量原有的权重表。
  if (get_int_float_map(weightobj, &wm) < 0) {
    return nullptr;
  }

  // 只改动输入列出的设备，其余已有项保持不变。
  for (auto i : wm) {
    // 将比例限制到零至一，再按满权重为 65536 的定点格式存入。
    self->inc->new_weight[i.first] = std::max(0.0, std::min(1.0, i.second)) * 0x10000;
  }
  Py_RETURN_NONE;
}

// 在增量内调整 CRUSH 兼容权重集，独立于设备相对权重表。
static PyObject *osdmap_inc_set_compat_weight_set_weights(
  BasePyOSDMapIncremental *self, PyObject *weightobj)
{
  map<int,double> wm;
  // 先验证全部输入，失败时不解码也不改写拓扑。
  if (get_int_float_map(weightobj, &wm) < 0) {
    return nullptr;
  }

  CrushWrapper crush;
  // 依赖创建增量时随附的完整 CRUSH 编码。
  ceph_assert(self->inc->crush.length());  // see new_incremental
  auto p = self->inc->crush.cbegin();
  // 从增量现有内容恢复拓扑，保留之前已写入的调整。
  decode(crush, p);
  // 为默认兼容权重集准备一个权重位置。
  crush.create_choose_args(CrushWrapper::DEFAULT_CHOOSE_ARGS, 1);
  // 逐个把节点权重交给兼容权重集接口，此处未逐项检查返回值。
  for (auto i : wm) {
    crush.choose_args_adjust_item_weightf(
      g_ceph_context,
      crush.choose_args_get(CrushWrapper::DEFAULT_CHOOSE_ARGS),
      i.first,
      { i.second },
      nullptr);
  }
  // 清空旧编码后再写回整张拓扑，避免两份编码串接。
  self->inc->crush.clear();
  crush.encode(self->inc->crush, CEPH_FEATURES_ALL);
  Py_RETURN_NONE;
}

// 将两种权重修改和增量读取分别暴露给 Python。
PyMethodDef BasePyOSDMapIncremental_methods[] = {
  {"_get_epoch", (PyCFunction)osdmap_inc_get_epoch, METH_NOARGS,
    "Get OSDMap::Incremental epoch"},
  {"_dump", (PyCFunction)osdmap_inc_dump, METH_NOARGS,
    "Dump OSDMap::Incremental"},
  {"_set_osd_reweights", (PyCFunction)osdmap_inc_set_osd_reweights,
    METH_O, "Set osd reweight values"},
  {"_set_crush_compat_weight_set_weights",
   (PyCFunction)osdmap_inc_set_compat_weight_set_weights, METH_O,
   "Set weight values in the pending CRUSH compat weight-set"},
  {NULL, NULL, 0, NULL}
};

// 绑定候选增量的对象大小、方法表和所有权收尾入口。
PyTypeObject BasePyOSDMapIncrementalType = {
  PyVarObject_HEAD_INIT(NULL, 0)
  "ceph_module.BasePyOSDMapIncremental", /* tp_name */
  sizeof(BasePyOSDMapIncremental),     /* tp_basicsize */
  0,                         /* tp_itemsize */
  (destructor)BasePyOSDMapIncremental_dealloc,      /* tp_dealloc */
  0,                         /* tp_print */
  0,                         /* tp_getattr */
  0,                         /* tp_setattr */
  0,                         /* tp_compare */
  0,                         /* tp_repr */
  0,                         /* tp_as_number */
  0,                         /* tp_as_sequence */
  0,                         /* tp_as_mapping */
  0,                         /* tp_hash */
  0,                         /* tp_call */
  0,                         /* tp_str */
  0,                         /* tp_getattro */
  0,                         /* tp_setattro */
  0,                         /* tp_as_buffer */
  Py_TPFLAGS_DEFAULT | Py_TPFLAGS_BASETYPE,        /* tp_flags */
  "Ceph OSDMapIncremental",  /* tp_doc */
  0,                         /* tp_traverse */
  0,                         /* tp_clear */
  0,                         /* tp_richcompare */
  0,                         /* tp_weaklistoffset */
  0,                         /* tp_iter */
  0,                         /* tp_iternext */
  BasePyOSDMapIncremental_methods,     /* tp_methods */
  0,                         /* tp_members */
  0,                         /* tp_getset */
  0,                         /* tp_base */
  0,                         /* tp_dict */
  0,                         /* tp_descr_get */
  0,                         /* tp_descr_set */
  0,                         /* tp_dictoffset */
  (initproc)BasePyOSDMapIncremental_init,                         /* tp_init */
  0,                         /* tp_alloc */
  0,                         /* tp_new */
};


// ----------

// 由地图传来的胶囊初始化可独立持有拓扑的包装对象。
static int
BasePyCRUSH_init(BasePyCRUSH *self,
    PyObject *args, PyObject *kwds)
{
    PyObject *crush_capsule = nullptr;
    static const char *kwlist[] = {"crush_capsule", NULL};

    // 此内部构造入口把参数解析失败视为致命错误。
    if (! PyArg_ParseTupleAndKeywords(args, kwds, "O",
                                      const_cast<char**>(kwlist),
                                      &crush_capsule)) {
      ceph_abort();
      return -1;
    }
    // 确认外层对象是胶囊，再按约定解释内部地址。
    ceph_assert(PyObject_TypeCheck(crush_capsule, &PyCapsule_Type));

    // 胶囊指向地图成员中的共享指针，不能直接当作拓扑地址使用。
    auto ptr_ref = (std::shared_ptr<CrushWrapper>*)(
        PyCapsule_GetPointer(crush_capsule, nullptr));

    // We passed a pointer to a shared pointer, which is weird, but
    // just enough to get it into the constructor: this is a real shared
    // pointer construction now, and then we throw away that pointer to
    // the shared pointer.
    // 复制共享引用，后续无需再访问原地图的成员地址。
    self->crush = *ptr_ref;
    ceph_assert(self->crush);

    return 0;
}

// 释放拓扑包装持有的共享份额，再归还 Python 对象内存。
static void
BasePyCRUSH_dealloc(BasePyCRUSH *self)
{
  // 若原地图仍持有同一拓扑，此操作不会销毁拓扑。
  self->crush.reset();
  Py_TYPE(self)->tp_free(self);
}

// 从所持拓扑生成供模块分析的 Python 结构。
static PyObject *crush_dump(BasePyCRUSH *self, PyObject *obj)
{
  PyFormatter f;
  // 由原生 CRUSH 包装输出节点、规则等信息。
  self->crush->dump(&f);
  return f.get();
}

// 按 CRUSH 节点编号查询名称。
static PyObject *crush_get_item_name(BasePyCRUSH *self, PyObject *args)
{
  int item;
  // 编号解析失败时保留 Python 参数错误。
  if (!PyArg_ParseTuple(args, "i:get_item_name", &item)) {
    return nullptr;
  }
  // 未知节点返回空值，调用方可与参数错误区分。
  if (!self->crush->item_exists(item)) {
    Py_RETURN_NONE;
  }
  // 把原生名称复制成 Python 字符串。
  return PyUnicode_FromString(self->crush->get_item_name(item));
}

// 读取节点的浮点权重，供模块比较放置比例。
static PyObject *crush_get_item_weight(BasePyCRUSH *self, PyObject *args)
{
  int item;
  // 只接受能解析为整数的节点编号。
  if (!PyArg_ParseTuple(args, "i:get_item_weight", &item)) {
    return nullptr;
  }
  // 不存在的节点返回空值，避免与合法零权重混淆。
  if (!self->crush->item_exists(item)) {
    Py_RETURN_NONE;
  }
  // 用浮点接口取得权重，免去 Python 侧定点换算。
  return PyFloat_FromDouble(self->crush->get_item_weightf(item));
}

// 枚举拓扑树根，范围由树结构决定。
static PyObject *crush_find_roots(BasePyCRUSH *self)
{
  set<int> roots;
  // 在原生集合中汇集不同根节点。
  self->crush->find_roots(&roots);
  PyFormatter f;
  f.open_array_section("roots");
  // 逐项输出根编号，保留集合顺序。
  for (auto root : roots) {
    f.dump_int("root", root);
  }
  f.close_section();
  return f.get();
}

// 枚举放置规则实际引用的 TAKE 起点。
static PyObject *crush_find_takes(BasePyCRUSH *self, PyObject *obj)
{
  set<int> takes;
  // 多条规则引用同一起点时只保留一个编号。
  self->crush->find_takes(&takes);
  PyFormatter f;
  f.open_array_section("takes");
  // 将去重后的起点依次写入返回数组。
  for (auto root : takes) {
    f.dump_int("root", root);
  }
  f.close_section();
  return f.get();
}

// 以指定 TAKE 起点为范围取得设备权重映射。
static PyObject *crush_get_take_weight_osd_map(BasePyCRUSH *self, PyObject *args)
{
  int root;
  // 解析规则起点的节点编号。
  if (!PyArg_ParseTuple(args, "i:get_take_weight_osd_map",
			&root)) {
    return nullptr;
  }
  map<int,float> wmap;

  // 未知起点直接返回空指针，不生成空权重表。
  if (!self->crush->item_exists(root)) {
    return nullptr;
  }

  // 由拓扑层展开该起点下的设备及其权重。
  self->crush->get_take_weight_osd_map(root, &wmap);
  PyFormatter f;
  f.open_object_section("weights");
  // 逐设备输出浮点权重，字典键采用编号的文本形式。
  for (auto& p : wmap) {
    string n = stringify(p.first);     // ick
    f.dump_float(n.c_str(), p.second);
  }
  f.close_section();
  return f.get();
}

// 绑定拓扑结构、节点属性和规则起点查询方法。
PyMethodDef BasePyCRUSH_methods[] = {
  {"_dump", (PyCFunction)crush_dump, METH_NOARGS, "Dump map"},
  {"_get_item_name", (PyCFunction)crush_get_item_name, METH_VARARGS,
    "Get item name"},
  {"_get_item_weight", (PyCFunction)crush_get_item_weight, METH_VARARGS,
    "Get item weight"},
  {"_find_roots", (PyCFunction)crush_find_roots, METH_NOARGS,
   "Find all tree roots"},
  {"_find_takes", (PyCFunction)crush_find_takes, METH_NOARGS,
    "Find distinct TAKE roots"},
  {"_get_take_weight_osd_map", (PyCFunction)crush_get_take_weight_osd_map,
    METH_VARARGS, "Get OSD weight map for a given TAKE root node"},
  {NULL, NULL, 0, NULL}
};

// 注册可派生的拓扑类型，通过初始化和释放入口管理共享引用。
PyTypeObject BasePyCRUSHType = {
  PyVarObject_HEAD_INIT(NULL, 0)
  "ceph_module.BasePyCRUSH", /* tp_name */
  sizeof(BasePyCRUSH),     /* tp_basicsize */
  0,                         /* tp_itemsize */
  (destructor)BasePyCRUSH_dealloc,      /* tp_dealloc */
  0,                         /* tp_print */
  0,                         /* tp_getattr */
  0,                         /* tp_setattr */
  0,                         /* tp_compare */
  0,                         /* tp_repr */
  0,                         /* tp_as_number */
  0,                         /* tp_as_sequence */
  0,                         /* tp_as_mapping */
  0,                         /* tp_hash */
  0,                         /* tp_call */
  0,                         /* tp_str */
  0,                         /* tp_getattro */
  0,                         /* tp_setattro */
  0,                         /* tp_as_buffer */
  Py_TPFLAGS_DEFAULT | Py_TPFLAGS_BASETYPE,        /* tp_flags */
  "Ceph OSDMapIncremental",  /* tp_doc */
  0,                         /* tp_traverse */
  0,                         /* tp_clear */
  0,                         /* tp_richcompare */
  0,                         /* tp_weaklistoffset */
  0,                         /* tp_iter */
  0,                         /* tp_iternext */
  BasePyCRUSH_methods,     /* tp_methods */
  0,                         /* tp_members */
  0,                         /* tp_getset */
  0,                         /* tp_base */
  0,                         /* tp_dict */
  0,                         /* tp_descr_get */
  0,                         /* tp_descr_set */
  0,                         /* tp_dictoffset */
  (initproc)BasePyCRUSH_init,                         /* tp_init */
  0,                         /* tp_alloc */
  0,                         /* tp_new */
};
