#ifndef CEPH_CRUSH_CRUSH_H
#define CEPH_CRUSH_CRUSH_H

#ifdef __KERNEL__
# include <linux/types.h>
#else
# include "crush_compat.h"
#endif

/*
 * CRUSH is a pseudo-random data distribution algorithm that
 * efficiently distributes input values (typically, data objects)
 * across a heterogeneous, structured storage cluster.
 *
 * The algorithm was originally described in detail in this paper
 * (although the algorithm has evolved somewhat since then):
 *
 *     https://ceph.com/assets/pdfs/weil-crush-sc06.pdf
 *
 * LGPL-2.1 or LGPL-3.0
 */


// 解码时用魔数识别 CRUSH 格式，图的更新版本由 OSDMap 另行维护。
#define CRUSH_MAGIC 0x00010000ul   /* for detecting algorithm revisions */

// 层级深度和规则槽数量各有独立上限。
#define CRUSH_MAX_DEPTH 10  /* max crush hierarchy depth */
#define CRUSH_MAX_RULES (1<<8)  /* max crush rule id */

// 设备和桶的权重以 65536 表示一个单位，桶需能累计多项。
#define CRUSH_MAX_DEVICE_WEIGHT (1000u * 0x10000u)
#define CRUSH_MAX_BUCKET_WEIGHT (65535u * 0x10000u)

// 独立选择过程中用未定标记区分尚待重试的位置。
#define CRUSH_ITEM_UNDEF  0x7ffffffe  /* undefined result (internal use only) */
/** @ingroup API
 * The equivalent of NULL for an item, i.e. the absence of an item.
 */
// 选择耗尽后仍缺失的结果可用此值保留分片位置。
#define CRUSH_ITEM_NONE   0x7fffffff

/*
 * CRUSH uses user-defined "rules" to describe how inputs should be
 * mapped to devices.  A rule consists of sequence of steps to perform
 * to generate the set of output devices.
 */
// 一步规则由操作码及两个有符号参数组成。
struct crush_rule_step {
	// 操作码决定解释器如何读取参数和改变当前选择。
	__u32 op;
	// 可存负桶号，也可存相对输出上限的数量偏移。
	__s32 arg1;
	// 选择步骤用第二参数指定目标层级，零对应设备。
	__s32 arg2;
};

/** @ingroup API
 */
// 规则编码保留固定数值，编译器写入后由映射器逐步解释。
enum crush_opcodes {
        /*! do nothing
         */
	// 空操作不改变当前选择。
	CRUSH_RULE_NOOP = 0,
	// 将起点编号放入工作向量。
	CRUSH_RULE_TAKE = 1,          /* arg1 = value to start with */
	// 按顺序收集成功选择的成员。
	CRUSH_RULE_CHOOSE_FIRSTN = 2, /* arg1 = num items to pick */
				      /* arg2 = type */
	// 独立填充各位置，失败的槽不会让后续分片前移。
	CRUSH_RULE_CHOOSE_INDEP = 3,  /* same */
	// 将当前选择追加到结果并清空工作集。
	CRUSH_RULE_EMIT = 4,          /* no args */
	// 先选指定故障域，再向下选叶设备。
	CRUSH_RULE_CHOOSELEAF_FIRSTN = 6,
	// 按独立位置选择故障域及其中的设备。
	CRUSH_RULE_CHOOSELEAF_INDEP = 7,

	// 覆盖后续选择的尝试总数，区别于图中记录的重试次数。
	CRUSH_RULE_SET_CHOOSE_TRIES = 8, /* override choose_total_tries */
	// 指定递归选叶的尝试预算。
	CRUSH_RULE_SET_CHOOSELEAF_TRIES = 9, /* override chooseleaf_descend_once */
	// 调整在同一桶内重新挑选的次数。
	CRUSH_RULE_SET_CHOOSE_LOCAL_TRIES = 10,
	// 调整转入后备排列搜索时使用的局部预算。
	CRUSH_RULE_SET_CHOOSE_LOCAL_FALLBACK_TRIES = 11,
	// 决定上层轮次如何参与选叶哈希。
	CRUSH_RULE_SET_CHOOSELEAF_VARY_R = 12,
	// 控制选叶递归的起始副本序号。
	CRUSH_RULE_SET_CHOOSELEAF_STABLE = 13,

	// 覆盖多步重试规则的整体下降次数。
	CRUSH_RULE_SET_MSR_DESCENTS = 14,
	// 单独限制多步重试中遇到局部碰撞时的尝试。
	CRUSH_RULE_SET_MSR_COLLISION_TRIES = 15,

	/* choose variant without FIRSTN|INDEP */
	// 在多步重试规则中指定本层要选的数量和类型。
	CRUSH_RULE_CHOOSE_MSR = 16
};

/*
 * for specifying choose num (arg1) relative to the max parameter
 * passed to do_rule
 */
// 零表示取满调用方请求的数量，负值从该数量中扣减。
#define CRUSH_CHOOSE_N            0
#define CRUSH_CHOOSE_N_MINUS(x)   (-(x))

// 规则头和紧随其后的指令作为一个内存块管理。
struct crush_rule {
	// 解释器最多遍历这么多步。
	__u32 len;
	// 保留旧规则集字段位置，当前按规则表下标定位。
	__u8 __unused_was_rule_mask_ruleset;
	// 普通与多步重试解释器由该类型分流。
	__u8 type;
	// 旧格式保留的下限字段，构造器初值为一。
	__u8 deprecated_min_size;
	// 旧格式保留的上限字段，当前输出容量由调用方传入。
	__u8 deprecated_max_size;
	// 尾随数组的存储由分配规则时一并预留。
	struct crush_rule_step steps[0];
};

// 分配字节数包含固定头和指定数量的完整指令。
#define crush_rule_size(len) (sizeof(struct crush_rule) + \
			      (len)*sizeof(struct crush_rule_step))

// 规则类型和单步操作码属于两套编号。
enum crush_rule_type {
	// 副本池的普通规则类型。
	CRUSH_RULE_TYPE_REPLICATED = 1,
	// 纠删码池的普通规则类型。
	CRUSH_RULE_TYPE_ERASURE = 3,
	// 多步重试按成功顺序输出。
	CRUSH_RULE_TYPE_MSR_FIRSTN = 4,
	// 多步重试保留各分片的输出位置。
	CRUSH_RULE_TYPE_MSR_INDEP = 5
};

/*
 * A bucket is a named container of other items (either devices or
 * other buckets).
 */

/** @ingroup API
 *
 * Items within a bucket are chosen with crush_do_rule() using one of
 * three algorithms representing a tradeoff between performance and
 * reorganization efficiency. If you are unsure of which bucket type
 * to use, we recommend using ::CRUSH_BUCKET_STRAW2.
 *
 * The table summarizes how the speed of each option measures up
 * against mapping stability when items are added or removed.
 *
 * 	Bucket Alg     Speed       Additions    Removals
 * 	------------------------------------------------
 * 	uniform         O(1)       poor         poor
 * 	list            O(n)       optimal      poor
 * 	straw2          O(n)       optimal      optimal
 */
// 桶算法同时约定内存布局及映射时使用的选择函数。
enum crush_algorithm {
       /*!
        * Devices are rarely added individually in a large system.
        * Instead, new storage is typically deployed in blocks of identical
        * devices, often as an additional shelf in a server rack or perhaps
        * an entire cabinet. Devices reaching their end of life are often
        * similarly decommissioned as a set (individual failures aside),
        * making it natural to treat them as a unit.  CRUSH uniform buckets
        * are used to represent an identical set of devices in such
        * circumstances. The key advantage in doing so is performance
        * related: CRUSH can map replicas into uniform buckets in constant
        * time. In cases where the uniformity restrictions are not
        * appropriate, other bucket types can be used.  If the size of a
        * uniform bucket changes, there is a complete reshuffling of data
        * between devices, much like conventional hash-based distribution
        * strategies.
        */
	// 等权成员可按伪随机排列取出。
	CRUSH_BUCKET_UNIFORM = 1,
        /*!
         * List buckets structure their contents as a linked list, and
         * can contain items with arbitrary weights.  To place a
         * replica, CRUSH begins at the head of the list with the most
         * recently added item and compares its weight to the sum of
         * all remaining items' weights.  Depending on the value of
         * hash( x , r , item), either the current item is chosen with
         * the appropriate probability, or the process continues
         * recursively down the list.  This is a natural and intuitive
         * choice for an expanding cluster: either an object is
         * relocated to the newest device with some appropriate
         * probability, or it remains on the older devices as before.
         * The result is optimal data migration when items are added
         * to the bucket. Items removed from the middle or tail of the
         * list, however, can result in a significant amount of
         * unnecessary movement, making list buckets most suitable for
         * circumstances in which they never (or very rarely) shrink.
         */
	// 列表从尾部向前用累计权重抽取。
	CRUSH_BUCKET_LIST = 2,
        /*! @cond INTERNAL */
	// 二叉树按左右子树权重逐层下降。
	CRUSH_BUCKET_TREE = 3,
	// 旧式抽签将哈希值与预计算签长相乘。
	CRUSH_BUCKET_STRAW = 4,
	/*! @endcond */
        /*!
         * List and tree buckets are structured such that a limited
         * number of hash values need to be calculated and compared to
         * weights in order to select a bucket item.  In doing so,
         * they divide and conquer in a way that either gives certain
         * items precedence (e. g., those at the beginning of a list)
         * or obviates the need to consider entire subtrees of items
         * at all. That improves the performance of the replica
         * placement process, but can also introduce suboptimal
         * reorganization behavior when the contents of a bucket
         * change due an addition, removal, or re-weighting of an
         * item.
         *
         * The straw2 bucket type allows all items to fairly "compete"
         * against each other for replica placement through a process
         * analogous to a draw of straws.  To place a replica, a straw
         * of random length is drawn for each item in the bucket.  The
         * item with the longest straw wins.  The length of each straw
         * is initially a value in a fixed range.  Each straw length
         * is scaled by a factor based on the item's weight so that
         * heavily weighted items are more likely to win the draw.
         * Although this process is almost twice as slow (on average)
         * than a list bucket and even slower than a tree bucket
         * (which scales logarithmically), straw2 buckets result in
         * optimal data movement between nested items when modified.
         */
	// 新式抽签按本次采用的权重缩放对数抽样值。
	CRUSH_BUCKET_STRAW2 = 5,
};
// 返回与图文本对应的算法名称，未知编号返回占位名。
extern const char *crush_bucket_alg_name(int alg);

/*
 * although tree was a legacy algorithm, it has been buggy, so
 * exclude it.
 */
// 旧配置按算法编号置位，未包含树和 straw2。
#define CRUSH_LEGACY_ALLOWED_BUCKET_ALGS (	\
		(1 << CRUSH_BUCKET_UNIFORM) |	\
		(1 << CRUSH_BUCKET_LIST) |	\
		(1 << CRUSH_BUCKET_STRAW))

/** @ingroup API
 *
 * A bucket contains __size__ __items__ which are either positive
 * numbers or negative numbers that reference other buckets and is
 * uniquely identified with __id__ which is a negative number.  The
 * __weight__ of a bucket is the cumulative weight of all its
 * children.  A bucket is assigned a ::crush_algorithm that is used by
 * crush_do_rule() to draw an item depending on its weight.  A bucket
 * can be assigned a strictly positive (> 0) __type__ defined by the
 * caller. The __type__ can be used by crush_do_rule(), when it is
 * given as an argument of a rule step.
 *
 * A pointer to crush_bucket can safely be cast into the following
 * structure, depending on the value of __alg__:
 *
 * - __alg__ == ::CRUSH_BUCKET_UNIFORM cast to crush_bucket_uniform
 * - __alg__ == ::CRUSH_BUCKET_LIST cast to crush_bucket_list
 * - __alg__ == ::CRUSH_BUCKET_STRAW2 cast to crush_bucket_straw2
 *
 * The weight of each item depends on the algorithm and the
 * information about it is available in the corresponding structure
 * (crush_bucket_uniform, crush_bucket_list or crush_bucket_straw2).
 *
 * See crush_map for more information on how __id__ is used
 * to reference the bucket.
 */
// 每种具体桶都把公共头放在首位，便于按算法转换指针。
struct crush_bucket {
	// 负桶号通过负一减去编号换算为桶表下标。
	__s32 id;        /*!< bucket identifier, < 0 and unique within a crush_map */
	// 标识主机、机架等层级，选择步骤按该值匹配。
	__u16 type;      /*!< > 0 bucket type, defined by the caller */
	// 决定按哪种布局解释头部之后的内存。
	__u8 alg;        /*!< the item selection ::crush_algorithm */
        /*! @cond INTERNAL */
	// 控制桶内抽取使用的哈希函数。
	__u8 hash;       /* which hash function to use, CRUSH_HASH_* */
	/*! @endcond */
	// 父级可引用的基础总重，采用十六位小数的定点表示。
	__u32 weight;    /*!< 16.16 fixed point cumulated children weight */
	// 子项数组的逻辑长度，树中可能包含已清零的中间位置。
	__u32 size;      /*!< size of the __items__ array */
        // 只保存子项编号，子桶对象由图的槽表持有。
        __s32 *items;    /*!< array of children: < 0 are buckets, >= 0 items */
};

/** @ingroup API
 *
 * Replacement weights for each item in a bucket. The size of the
 * array must be exactly the size of the straw2 bucket, just as the
 * item_weights array.
 *
 */
// 一组权重描述某个输出位置对整个桶的偏好。
struct crush_weight_set {
  // 每个定点值按子项下标对应一个候选成员。
  __u32 *weights; /*!< 16.16 fixed point weights in the same order as items */
  // 记录本组覆盖的子项数，调用方须与桶长度保持一致。
  __u32 size;     /*!< size of the __weights__ array */
};

/** @ingroup API
 *
 * Replacement weights and ids for a given straw2 bucket, for
 * placement purposes.
 *
 * When crush_do_rule() chooses the Nth item from a straw2 bucket, the
 * replacement weights found at __weight_set[N]__ are used instead of
 * the weights from __item_weights__. If __N__ is greater than
 * __weight_set_positions__, the weights found at __weight_set_positions-1__ are
 * used instead. For instance if __weight_set__ is:
 *
 *    [ [ 0x10000, 0x20000 ],   // position 0
 *      [ 0x20000, 0x40000 ] ]  // position 1
 *
 * choosing the 0th item will use position 0 weights [ 0x10000, 0x20000 ]
 * choosing the 1th item will use position 1 weights [ 0x20000, 0x40000 ]
 * choosing the 2th item will use position 1 weights [ 0x20000, 0x40000 ]
 * etc.
 *
 */
// 单个 straw2 桶可独立替换哈希编号和各输出位置的权重。
struct crush_choose_arg {
  // 非空时替换抽签的哈希输入，胜出后仍返回原桶中的编号。
  __s32 *ids;                           /*!< values to use instead of items */
  // 替代编号数需要随子项增删同步变化。
  __u32 ids_size;                       /*!< size of the __ids__ array */
  // 空指针回退到桶的基础权重表。
  struct crush_weight_set *weight_set;  /*!< weight replacements for a given position */
  // 非空表至少需一组，超出范围的输出位置复用最后一组。
  __u32 weight_set_positions;           /*!< size of the __weight_set__ array */
};

/** @ingroup API
 *
 * Replacement weights and ids for each bucket in the crushmap. The
 * __size__ of the __args__ array must be exactly the same as the
 * __map->max_buckets__.
 *
 * The __crush_choose_arg__ at index N will be used when choosing
 * an item from the bucket __map->buckets[N]__ bucket, provided it
 * is a straw2 bucket.
 *
 */
// 一套选择参数与图的桶槽一一对齐，由外围按池号或默认键选取。
struct crush_choose_arg_map {
  // 映射时按负一减去桶号取本桶参数。
  struct crush_choose_arg *args; /*!< replacement for each bucket in the crushmap */
  // 分配时应覆盖全部桶槽，包括空槽。
  __u32 size;                    /*!< size of the __args__ array */
};

/** @ingroup API
 * The weight of each item in the bucket when
 * __h.alg__ == ::CRUSH_BUCKET_UNIFORM.
 */
// 等权桶无需为每个成员单独存储权重。
struct crush_bucket_uniform {
       // 公共头保存编号顺序和总重。
       struct crush_bucket h; /*!< generic bucket information */
	// 所有位置共享此值，调权会同时影响全桶。
	__u32 item_weight;  /*!< 16.16 fixed point weight for each item */
};

/** @ingroup API
 * The weight of each item in the bucket when
 * __h.alg__ == ::CRUSH_BUCKET_LIST.
 *
 * The weight of __h.items[i]__ is __item_weights[i]__ for i in
 * [0,__h.size__[. The __sum_weight__[i] is the sum of the __item_weights[j]__
 * for j in [0,i[.
 *
 */
// 列表桶以空间换取逆向抽取时可直接读取的前缀和。
struct crush_bucket_list {
        // 公共头的子项顺序同时限定累计顺序。
        struct crush_bucket h; /*!< generic bucket information */
	// 按位置保存单项定点权重。
	__u32 *item_weights;  /*!< 16.16 fixed point weight for each item */
	// 每项累计到自身为止，修改前项会影响其后全部累计值。
	__u32 *sum_weights;   /*!< 16.16 fixed point sum of the weights */
};

// 树把子项放在奇数节点，偶数节点保存子树汇总。
struct crush_bucket_tree {
	// 公共头里的编号按叶序排列，删除时可能保留内部空位。
	struct crush_bucket h;  /* note: h.size is _tree_ size, not number of
				   actual items */
	// 节点数组长度，非空完整布局的根位于中点。
	__u8 num_nodes;
	// 按节点号读取叶权重或内部子树总重。
	__u32 *node_weights;
};

// 旧式抽签需要同时保留基础权重和推算出的签长。
struct crush_bucket_straw {
	// 公共头提供哈希算法和参与比较的编号。
	struct crush_bucket h;
	// 调权后根据整组单重重新标定签长。
	__u32 *item_weights;   /* 16-bit fixed point */
	// 定点签长与哈希低位相乘后比较大小。
	__u32 *straws;         /* 16-bit fixed point */
};

/** @ingroup API
 * The weight of each item in the bucket when
 * __h.alg__ == ::CRUSH_BUCKET_STRAW2.
 *
 * The weight of __h.items[i]__ is __item_weights[i]__ for i in
 * [0,__h.size__].
 */
// straw2 在映射时直接由权重计算得分。
struct crush_bucket_straw2 {
        // 公共头的编号是最终返回值的来源。
        struct crush_bucket h; /*!< generic bucket information */
	// 未指定位置覆盖时按此数组取单重。
	__u32 *item_weights;   /*!< 16.16 fixed point weight for each item */
};



/** @ingroup API
 *
 * A crush map define a hierarchy of crush_bucket that end with leaves
 * (buckets and leaves are called items) and a set of crush_rule to
 * map an integer to items with the crush_do_rule() function.
 *
 */
// 图保存共享拓扑与选择参数，执行时的可变排列另放在工作区中。
struct crush_map {
        /*! An array of crush_bucket pointers of size __max_buckets__.
         * An element of the array may be NULL if the bucket was removed with
         * crush_remove_bucket(). The buckets must be added with crush_add_bucket().
         * The bucket found at __buckets[i]__ must have a crush_bucket.id == -1-i.
         */
	// 桶号负一对应首槽，空指针表示未占用。
	struct crush_bucket **buckets;
        /*! An array of crush_rule pointers of size __max_rules__.
         * An element of the array may be NULL if the rule was removed (there is
         * no API to do so but there may be one in the future). The rules must be added
         * with crush_add_rule().
         */
	// 直接按规则号索引，调用方还须保证槽内有规则。
	struct crush_rule **rules;
        // 桶表容量也决定工作区指针表的长度。
        __s32 max_buckets; /*!< the size of __buckets__ */
	// 规则表长度包含跳号留下的空槽。
	__u32 max_rules; /*!< the size of __rules__ */
        /*! The value of the highest item stored in the crush_map + 1
         */
	// 桶扫描给出最大设备编号加一，无设备时为零，CrushWrapper 还会按名称表抬高上界。
	__s32 max_devices;

	/*! Backward compatibility tunable. It implements a bad solution
         * and must always be set to 0 except for backward compatibility
         * purposes
         */
	// 碰撞后留在当前桶继续挑选的局部重试预算。
	__u32 choose_local_tries;
	/*! Backward compatibility tunable. It implements a bad solution
         * and must always be set to 0 except for backward compatibility
         * purposes
         */
	// 启用后可改用桶内排列搜索剩余候选。
	__u32 choose_local_fallback_tries;
	/*! Tunable. The default value when the CHOOSE_TRIES or
         * CHOOSELEAF_TRIES steps are omitted in a rule. See the
         * documentation for crush_rule_set_step() for more
         * information
         */
	// 普通选择默认尝试总次数为此值加一。
	__u32 choose_total_tries;
	/*! Backward compatibility tunable. It should always be set
         *  to 1 except for backward compatibility. Implemented in 2012
         *  it was generalized late 2013 and is mostly unused except
         *  in one border case, reason why it must be set to 1.
         *
         *  Attempt chooseleaf inner descent once for firstn mode; on
         *  reject retry outer descent.  Note that this does *not*
         *  apply to a collision: in that case we will retry as we
         *  used to.
         */
	// 首选模式下未显式指定选叶次数时控制是否只向下尝试一次。
	__u32 chooseleaf_descend_once;
	/*! Backward compatibility tunable. It is a fix for bad
         *  mappings implemented in 2014 at
         *  https://github.com/ceph/ceph/pull/1185. It should always
         *  be set to 1 except for backward compatibility.
         *
         *  If non-zero, feed r into chooseleaf, bit-shifted right by
	 *  (r-1) bits.  a value of 1 is best for new clusters.  for
	 *  legacy clusters that want to limit reshuffling, a value of
	 *  3 or 4 will make the mappings line up a bit better with
	 *  previous mappings.
         */
	// 非零时将外层轮次右移该值减一位后传给选叶递归。
	__u8 chooseleaf_vary_r;

	/*! Backward compatibility tunable. It is an improvement that
         *  avoids unnecessary mapping changes, implemented at
         *  https://github.com/ceph/ceph/pull/6572 and explained in
         *  this post: "chooseleaf may cause some unnecessary pg
         *  migrations" in October 2015
         *  https://www.mail-archive.com/ceph-devel@vger.kernel.org/msg26075.html
         *  It should always be set to 1 except for backward compatibility.
         */
	// 启用时递归从副本零开始，减少其他副本变化引起的重排。
	__u8 chooseleaf_stable;

	/*! Sets total descents for MSR rules */
	// 多步重试规则可从上层重新下降的次数预算。
	__u32 msr_descents;

	/*! Sets local collision retries for MSR rules */
	// 多步选择在当前层解决碰撞的尝试预算。
	__u32 msr_collision_tries;

        /*! @cond INTERNAL */
	/* This value is calculated after decode or construction by
	   the builder. It is exposed here (rather than having a
	   'build CRUSH working space' function) so that callers can
	   reserve a static buffer, allocate space on the stack, or
	   otherwise avoid calling into the heap allocator if they
	   want to. The size of the working space depends on the map,
	   while the size of the scratch vector passed to the mapper
	   depends on the size of the desired result set.

	   Nothing stops the caller from allocating both in one swell
	   foop and passing in two points, though. */
	// 按拓扑计算的工作区字节数，另需按结果上限预留向量。
	size_t working_size;

// 用户态保留旧式签长计算版本及按算法编号置位的允许集合。
#ifndef __KERNEL__
	/*! @endcond */
	/*! Backward compatibility tunable. It is a fix for the straw
         *  scaler values for the straw algorithm which is deprecated
         *  (straw2 replaces it) implemented at
         *  https://github.com/ceph/ceph/pull/3057. It should always
         *  be set to 1 except for backward compatibility.
         *
	 */
	__u8 straw_calc_version;

        /*! @cond INTERNAL */
	/*
	 * allowed bucket algs is a bitmask, here the bit positions
	 * are CRUSH_BUCKET_*.  note that these are *bits* and
	 * CRUSH_BUCKET_* values are not, so we need to or together (1
	 * << CRUSH_BUCKET_WHATEVER).  The 0th bit is not used to
	 * minimize confusion (bucket type values start at 1).
	 */
	__u32 allowed_bucket_algs;

	__u32 *choose_tries;
#endif
	/*! @endcond */
};


/* crush.c */
/** @ingroup API
 *
 * Return the 16.16 fixed point weight of the item at __pos__ (zero
 * based index) within the bucket __b__. If __pos__ is negative or
 * greater or equal to the number of items in the bucket, return 0.
 *
 * @param b the bucket containing items
 * @param pos the zero based index of the item
 *
 * @returns the 16.16 fixed point item weight
 */
// 按桶内位置查询基础单重，越界与零重都返回零。
extern int crush_get_bucket_item_weight(const struct crush_bucket *b, int pos);
// 释放等权桶及其编号数组。
extern void crush_destroy_bucket_uniform(struct crush_bucket_uniform *b);
// 列表销毁包含单重和前缀和两张表。
extern void crush_destroy_bucket_list(struct crush_bucket_list *b);
// 释放叶编号和全部节点权重。
extern void crush_destroy_bucket_tree(struct crush_bucket_tree *b);
// 旧式抽签的签长数组随桶释放。
extern void crush_destroy_bucket_straw(struct crush_bucket_straw *b);
// 回收 straw2 基础数组，外部覆盖参数另行管理。
extern void crush_destroy_bucket_straw2(struct crush_bucket_straw2 *b);
/** @ingroup API
 *
 * Deallocate a bucket created via crush_add_bucket().
 *
 * @param b the bucket to deallocate
 */
// 销毁单桶前须确保槽表和父桶不再引用它。
extern void crush_destroy_bucket(struct crush_bucket *b);
/** @ingroup API
 *
 * Deallocate a rule created via crush_add_rule().
 *
 * @param r the rule to deallocate
 */
// 规则和步骤一起释放，已挂接的规则由图统一回收。
extern void crush_destroy_rule(struct crush_rule *r);
/** @ingroup API
 *
 * Deallocate the __map__, previously allocated with crush_create.
 *
 * @param map the crush map
 */
// 结束所有映射访问后再释放图及其拥有的桶和规则。
extern void crush_destroy(struct crush_map *map);

// 将从零开始的叶序映射到一、三、五等奇数节点号。
static inline int crush_calc_tree_node(int i)
{
	return ((i+1) << 1)-1;
}

// 将桶算法转为文本名，未识别的编号统一返回未知名称。
static inline const char *crush_alg_name(int alg)
{
	switch (alg) {
	case CRUSH_BUCKET_UNIFORM:
		return "uniform";
	case CRUSH_BUCKET_LIST:
		return "list";
	case CRUSH_BUCKET_TREE:
		return "tree";
	case CRUSH_BUCKET_STRAW:
		return "straw";
	case CRUSH_BUCKET_STRAW2:
		return "straw2";
	default:
		return "unknown";
	}
}

/* ---------------------------------------------------------------------
			       Private
   --------------------------------------------------------------------- */

/* These data structures are private to the CRUSH implementation. They
   are exposed in this header file because builder needs their
   definitions to calculate the total working size.

   Moving this out of the crush map allow us to treat the CRUSH map as
   immutable within the mapper and removes the requirement for a CRUSH
   map lock. */

// 同一张只读图可由不同映射调用配合各自的排列缓存使用。
struct crush_work_bucket {
	// 输入变化时旧排列不能继续沿用。
	__u32 perm_x; /* @x for which *perm is defined */
	// 零表示尚未生成，特殊值 0xffff 表示仅快速选出了首项。
	__u32 perm_n; /* num elements of *perm that are permuted/defined */
	// 存放子项下标，真正的编号还要从桶内读取。
	__u32 *perm;  /* Permutation of the bucket's items */
} __attribute__ ((packed));

// 单次映射的可变状态按桶槽组织，避免共享图上的排列写入。
struct crush_work {
	// 指针表覆盖所有槽，实际桶才需要各自的排列区。
	struct crush_work_bucket **work; /* Per-bucket working store */
};

#endif
