/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 Intel Corporation All Rights Reserved
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifdef __KERNEL__
# include <linux/string.h>
# include <linux/slab.h>
# include <linux/bug.h>
# include <linux/kernel.h>
# include <linux/crush/crush.h>
# include <linux/crush/hash.h>
#else
# include "crush_compat.h"
# include "crush.h"
# include "hash.h"
#endif
#include "crush_ln_table.h"
#include "mapper.h"

#define dprintk(args...) /* printf(args) */

#define MIN(x, y) ((x) > (y) ? (y) : (x))
#define MAX(y, x) ((x) < (y) ? (y) : (x))

/*
 * Implement the core CRUSH mapping algorithm.
 */

/*
 * bucket choose methods
 *
 * For each bucket algorithm, we have a "choose" method that, given a
 * crush input @x and replica position (usually, position in output set) @r,
 * will produce an item in the bucket.
 */

/*
 * Choose based on a random permutation of the bucket.
 *
 * We used to use some prime number arithmetic to do this, but it
 * wasn't very random, and had some other bad behaviors.  Instead, we
 * calculate an actual random permutation of the bucket members.
 * Since this is expensive, we optimize for the r=0 case, which
 * captures the vast majority of calls.
 */
// 按需生成桶成员下标的排列，让同一输入的各次选择共享已排好的前缀。
static int bucket_perm_choose(const struct crush_bucket *bucket,
			      struct crush_work_bucket *work,
			      int x, int r)
{
	// 桶必须非空，选择序号对桶大小取模后定位到排列中的一项。
	unsigned int pr = r % bucket->size;
	unsigned int i, s;

	/* start a new permutation if @x has changed */
	// 每桶只缓存一个输入的排列，长度为零时即使 x 恰好为零也要重新生成。
	if (work->perm_x != (__u32)x || work->perm_n == 0) {
		dprintk("bucket %d new x=%d\n", bucket->id, x);
		// 先记录本次输入，后续访问才能判断已排前缀是否仍可用。
		work->perm_x = x;

		/* optimize common r=0 case */
		// 只取首项时无需填满整个下标数组。
		if (pr == 0) {
			// 把桶编号混入散列，使不同桶即使大小相同也能得到不同的排列。
			s = crush_hash32_3(bucket->hash, x, bucket->id, 0) %
				bucket->size;
			work->perm[0] = s;
			// 用特殊值表示仅首项有效，尚未完成与原位置的交换。
			work->perm_n = 0xffff;   /* magic value, see below */
			goto out;
		}

		// 首次就要后面的位置时，从按原顺序排列的下标开始洗牌。
		for (i = 0; i < bucket->size; i++)
			work->perm[i] = i;
		work->perm_n = 0;
	// 同一输入再次访问仅缓存首项的排列时，才补齐其余下标。
	} else if (work->perm_n == 0xffff) {
		/* clean up after the r=0 case above */
		for (i = 1; i < bucket->size; i++)
			work->perm[i] = i;
		// 把下标零放回首项原来的位置，避免同一成员在排列中出现两次。
		work->perm[work->perm[0]] = 0;
		work->perm_n = 1;
	}

	/* calculate permutation up to pr */
	for (i = 0; i < work->perm_n; i++)
		dprintk(" perm_choose have %d: %d\n", i, work->perm[i]);
	// 已排好的位置不再改动，只扩展到本次请求的下标。
	while (work->perm_n <= pr) {
		unsigned int p = work->perm_n;
		/* no point in swapping the final entry */
		// 末尾只剩一个候选，不必再散列。
		if (p < bucket->size - 1) {
			// 以当前前缀长度为散列参数，只从尚未固定的后缀选交换对象。
			i = crush_hash32_3(bucket->hash, x, bucket->id, p) %
				(bucket->size - p);
			// 偏移为零表示当前位置本身中选。
			if (i) {
				unsigned int t = work->perm[p + i];
				work->perm[p + i] = work->perm[p];
				work->perm[p] = t;
			}
			dprintk(" perm_choose swap %d with %d\n", p, p+i);
		}
		// 即使没有交换，该位置也已固定。
		work->perm_n++;
	}
	for (i = 0; i < bucket->size; i++)
		dprintk(" perm_choose  %d: %d\n", i, work->perm[i]);

	// 缓存存的是桶内下标，快速路径已直接算出同样的 s。
	s = work->perm[pr];
out:
	dprintk(" perm_choose %d sz=%d x=%d r=%d (%d) s=%d\n", bucket->id,
		bucket->size, x, r, pr, s);
	// 返回拓扑中的成员编号，负值仍需按子桶解释。
	return bucket->items[s];
}

/* uniform */
// 等权桶直接按排列取成员，无需比较各项权重。
static int bucket_uniform_choose(const struct crush_bucket_uniform *bucket,
				 struct crush_work_bucket *work, int x, int r)
{
	return bucket_perm_choose(&bucket->h, work, x, r);
}

/* list */
// 从尾部逐项判断是否命中，把未命中的机会留给前面的成员。
static int bucket_list_choose(const struct crush_bucket_list *bucket,
			      int x, int r)
{
	int i;

	// 每轮只在下标零到 i 的权重总和内抽取。
	for (i = bucket->h.size-1; i >= 0; i--) {
		// 成员和所属桶都参与散列，r 改变时可重新抽取。
		__u64 w = crush_hash32_4(bucket->h.hash, x, bucket->h.items[i],
					 r, bucket->h.id);
		// 保留低十六位作为分母为 65536 的随机分子。
		w &= 0xffff;
		dprintk("list_choose i=%d x=%d r=%d item %d weight %x "
			"sw %x rand %llx",
			i, x, r, bucket->h.items[i], bucket->item_weights[i],
			bucket->sum_weights[i], w);
		// 用宽整数乘前缀总权重，再右移还原到与单项权重相同的尺度。
		w *= bucket->sum_weights[i];
		w = w >> 16;
		/*dprintk(" scaled %llx\n", w);*/
		// 落入当前成员所占的份额就停止，余下前缀不用再查。
		if (w < bucket->item_weights[i]) {
			return bucket->h.items[i];
		}
	}

	dprintk("bad list sums for bucket %d\n", bucket->h.id);
	// 所有比较都未命中时仍返回首项，例如整个列表权重为零。
	return bucket->h.items[0];
}


/* (binary) tree */
// 用正节点编号末尾连续的零位数表示它离叶层的高度。
static int height(int n)
{
	int h = 0;
	// 逐位去掉低位零并计数，遇到第一个一时就得到节点高度。
	while ((n & 1) == 0) {
		h++;
		n = n >> 1;
	}
	return h;
}

// 高度为 h 的内部节点向左偏移 2^(h-1) 就是左孩子，例如节点 4 的左孩子是 2。
static int left(int x)
{
	int h = height(x);
	return x - (1 << (h-1));
}

// 右孩子与左孩子相对父节点对称，只有非叶节点才能使用这个位移。
static int right(int x)
{
	int h = height(x);
	return x + (1 << (h-1));
}

// 树把成员放在奇数位置，偶数位置保存子树汇总权重。
static int terminal(int x)
{
	return x & 1;
}

// 沿桶内权重树选到叶节点，再用叶节点对应的下标取出成员编号。
static int bucket_tree_choose(const struct crush_bucket_tree *bucket,
			      int x, int r)
{
	int n;
	__u32 w;
	__u64 t;

	/* start at root */
	// 数组中点是整棵权重树的根，节点零不参与选择。
	n = bucket->num_nodes >> 1;

	// 只有内部节点才需要在左右子树之间分配机会。
	while (!terminal(n)) {
		int l;
		/* pick point in [0, w) */
		// 当前节点的总权重给出本轮抽取区间的宽度。
		w = bucket->node_weights[n];
		// 把节点号也混入散列，取乘积高三十二位将散列缩放到权重区间。
		t = (__u64)crush_hash32_4(bucket->h.hash, x, n, r,
					  bucket->h.id) * (__u64)w;
		t = t >> 32;

		/* descend to the left or right? */
		// 左子树占据区间前段，其余抽取值都走右子树。
		l = left(n);
		if (t < bucket->node_weights[l])
			n = l;
		else
			n = right(n);
	}

	// 奇数叶编号为两倍成员下标加一，右移一位还原下标。
	return bucket->h.items[n >> 1];
}


/* straw */

// 旧版 straw 算法按预先计算的签长放大抽签值。
static int bucket_straw_choose(const struct crush_bucket_straw *bucket,
			       int x, int r)
{
	__u32 i;
	int high = 0;
	__u64 high_draw = 0;
	__u64 draw;

	// 遍历全部成员，分别用成员编号和本次选择序号生成签值。
	for (i = 0; i < bucket->h.size; i++) {
		draw = crush_hash32_3(bucket->h.hash, x, bucket->h.items[i], r);
		draw &= 0xffff;
		// 低十六位乘签长后才可跨成员比较。
		draw *= bucket->straws[i];
		// 首项建立基准，平局时保留桶中靠前的成员。
		if (i == 0 || draw > high_draw) {
			high = i;
			high_draw = draw;
		}
	}
	return bucket->h.items[high];
}

/* compute 2^44*log2(input+1) */
// 用整数查表近似计算以二为底的对数，供 straw2 比较候选。
static __u64 crush_ln(unsigned int xin)
{
	unsigned int x = xin;
	int iexpon, index1, index2;
	__u64 RH, LH, LL, xl64, result;

	// 十六位输入加一后最小为一，避免对零求对数。
	x++;

	/* normalize input */
	iexpon = 15;

	// figure out number of bits we need to shift and
	// do it in one step instead of iteratively
	// 最高有效位尚未到第十五位时才需左移，65536 也可直接查表。
	if (!(x & 0x18000)) {
	  int bits = __builtin_clz(x & 0x1FFFF) - 16;
	  x <<= bits;
	  // 指数扣除归一化时左移的位数，抵消对数值的增量。
	  iexpon = 15 - bits;
	}

	// 高位决定粗略区间，索引乘二以同时定位倒数和对数两项。
	index1 = (x >> 8) << 1;
	/* RH ~ 2^56/index1 */
	RH = __RH_LH_tbl[index1 - 256];
	/* LH ~ 2^48 * log2(index1/256) */
	LH = __RH_LH_tbl[index1 + 1 - 256];

	/* RH*x ~ 2^48 * (2^15 + xf), xf<2^8 */
	// 乘区间起点的倒数后去掉定点缩放，得到计算区间内修正量的依据。
	xl64 = (__s64)x * RH;
	xl64 >>= 48;

	// 指数部分左移四十四位，与最终小数部分对齐。
	result = iexpon;
	result <<= (12 + 32);

	// 低八位定位细分表，补偿只取高位查表丢失的精度。
	index2 = xl64 & 0xff;
	/* LL ~ 2^48*log2(1.0+index2/2^15) */
	LL = __LL_tbl[index2];

	// 先按四十八位小数精度合并两张表的结果。
	LH = LH + LL;

	// 舍去四位后与指数部分相加，得到带四十四位小数的定点结果。
	LH >>= (48 - 12 - 32);
	result += LH;

	return result;
}


/*
 * straw2
 *
 * Suppose we have two osds: osd.0 and osd.1, with weight 8 and 4 respectively, It means:
 *   a). For osd.0, the time interval between each io request apply to exponential distribution 
 *       with lamba equals 8
 *   b). For osd.1, the time interval between each io request apply to exponential distribution 
 *       with lamba equals 4
 *   c). If we apply to each osd's exponential random variable, then the total pgs on each osd
 *       is proportional to its weight.
 *
 * for reference, see:
 *
 * http://en.wikipedia.org/wiki/Exponential_distribution#Distribution_of_the_minimum_of_exponential_random_variables
 */

// 按调用方传入的位置选择 straw2 的整组成员权重。
static inline __u32 *get_choose_arg_weights(const struct crush_bucket_straw2 *bucket,
                                            const struct crush_choose_arg *arg,
                                            int position)
{
	// 桶没有覆盖配置或只覆盖了编号时，沿用原始成员权重。
	if ((arg == NULL) || (arg->weight_set == NULL))
		return bucket->item_weights;
	// 超出已配置位置的选择共用最后一组权重。
	if (position >= arg->weight_set_positions)
		position = arg->weight_set_positions - 1;
	return arg->weight_set[position].weights;
}

// 独立选择参与散列的编号数组，允许只覆盖编号而沿用原权重。
static inline __s32 *get_choose_arg_ids(const struct crush_bucket_straw2 *bucket,
					const struct crush_choose_arg *arg)
{
	// 缺少替代编号时使用拓扑中的实际成员编号。
	if ((arg == NULL) || (arg->ids == NULL))
		return bucket->h.items;
	return arg->ids;
}

/*
 * Compute exponential random variable using inversion method.
 *
 * for reference, see the exponential distribution example at:  
 * https://en.wikipedia.org/wiki/Inverse_transform_sampling#Examples
 */
// 把确定性的散列样本换算成可按权重比较的有符号分数。
static inline __s64 generate_exponential_distribution(int type, int x, int y, int z, 
                                                      int weight)
{
	// 由桶的散列算法、映射输入、成员编号和选择序号共同决定样本。
	unsigned int u = crush_hash32_3(type, x, y, z);
	u &= 0xffff;

	/*
	 * for some reason slightly less than 0x10000 produces
	 * a slightly more accurate distribution... probably a
	 * rounding effect.
	 *
	 * the natural log lookup table maps [0,0xffff]
	 * (corresponding to real numbers [1/0x10000, 1] to
	 * [0, 0xffffffffffff] (corresponding to real numbers
	 * [-11.090355,0]).
	 */
	// 减去按同一倍率表示的 16，相当于先将样本加一再除以 65536 后取对数。
	__s64 ln = crush_ln(u) - 0x1000000000000ll;

	/*
	 * divide by 16.16 fixed-point weight.  note
	 * that the ln value is negative, so a larger
	 * weight means a larger (less negative) value
	 * for draw.
	 */
	// 调用方已排除零权重，同样的负分除以更大权重后更接近零。
	return div64_s64(ln, weight);
}

// straw2 用各成员的加权对数分数选出最大者。
static int bucket_straw2_choose(const struct crush_bucket_straw2 *bucket,
				int x, int r, const struct crush_choose_arg *arg,
                                int position)
{
	unsigned int i, high = 0;
	__s64 draw, high_draw = 0;
        // 位置决定使用哪组权重，同一桶的不同位置可以有不同偏好。
        __u32 *weights = get_choose_arg_weights(bucket, arg, position);
        // 替代编号只改变散列输入，最终仍用获胜下标查原桶。
        __s32 *ids = get_choose_arg_ids(bucket, arg);
	for (i = 0; i < bucket->h.size; i++) {
                dprintk("weight 0x%x item %d\n", weights[i], ids[i]);
		// 正权重才参与除法，零权重用最小有符号值垫底。
		if (weights[i]) {
			draw = generate_exponential_distribution(bucket->h.hash, x, ids[i], r, weights[i]);
		} else {
			draw = S64_MIN;
		}

		// 首项无条件入选，因此全零权重时仍会返回首项。
		if (i == 0 || draw > high_draw) {
			high = i;
			high_draw = draw;
		}
	}

	// 将获胜下标还原成实际设备或子桶编号。
	return bucket->h.items[high];
}


// 按桶记录的算法分派一次选择，只返回直接成员。
static int crush_bucket_choose(const struct crush_bucket *in,
			       struct crush_work_bucket *work,
			       int x, int r,
                               const struct crush_choose_arg *arg,
                               int position)
{
	dprintk(" crush_bucket_choose %d x=%d r=%d\n", in->id, x, r);
	// 空桶没有合法候选，调用方应在进入算法前处理。
	BUG_ON(in->size == 0);
	switch (in->alg) {
	case CRUSH_BUCKET_UNIFORM:
		// 等权选择会更新该桶在本次工作区中的排列。
		return bucket_uniform_choose(
			(const struct crush_bucket_uniform *)in,
			work, x, r);
	case CRUSH_BUCKET_LIST:
		// 列表桶依赖构建时维护的前缀权重。
		return bucket_list_choose((const struct crush_bucket_list *)in,
					  x, r);
	case CRUSH_BUCKET_TREE:
		// 树桶按内部节点累积权重下降。
		return bucket_tree_choose((const struct crush_bucket_tree *)in,
					  x, r);
	case CRUSH_BUCKET_STRAW:
		// 旧版抽签使用桶内签长，不读取位置权重。
		return bucket_straw_choose(
			(const struct crush_bucket_straw *)in,
			x, r);
	case CRUSH_BUCKET_STRAW2:
		// 只有 straw2 分支把可选的编号和位置权重传入抽签。
		return bucket_straw2_choose(
			(const struct crush_bucket_straw2 *)in,
			x, r, arg, position);
	default:
		dprintk("unknown bucket %d alg %d\n", in->id, in->alg);
		// 未识别的算法退回首项，调用者不会收到专门的错误码。
		return in->items[0];
	}
}

/*
 * true if device is marked "out" (failed, fully offloaded)
 * of the cluster
 */
// 按 OSDMap 提供的设备权重判定本次映射是否排除该叶子，存活状态由上层另查。
static int is_out(const struct crush_map *map,
		  const __u32 *weight, int weight_max,
		  int item, int x)
{
	// 权重表按设备编号索引，表外设备一律排除。
	if (item >= weight_max)
		return 1;
	// 十六位小数格式的 1.0 及以上总是通过。
	if (weight[item] >= 0x10000)
		return 0;
	// 零权重无条件排除，不必再散列。
	if (weight[item] == 0)
		return 1;
	// 中间权重是通过阈值，散列不含重试序号，同一输入重选同一设备仍得相同判断。
	if ((crush_hash32_2(CRUSH_HASH_RJENKINS1, x, item) & 0xffff)
	    < weight[item])
		return 0;
	// 样本达到或超过阈值时，选择器需另找候选。
	return 1;
}

/**
 * crush_choose_firstn - choose numrep distinct items of given type
 * @map: the crush_map
 * @bucket: the bucket we are choose an item from
 * @x: crush input value
 * @numrep: the number of items to choose
 * @type: the type of item to choose
 * @out: pointer to output vector
 * @outpos: our position in that vector
 * @out_size: size of the out vector
 * @tries: number of attempts to make
 * @recurse_tries: number of attempts to have recursive chooseleaf make
 * @local_retries: localized retries
 * @local_fallback_retries: localized fallback retries
 * @recurse_to_leaf: true if we want one device under each item of given type (chooseleaf instead of choose)
 * @stable: stable mode starts rep=0 in the recursive call for all replicas
 * @vary_r: pass r to recursive calls
 * @out2: second output vector for leaf items (if @recurse_to_leaf)
 * @parent_r: r value passed from the parent
 */
// FIRSTN 逐个尝试副本，只把成功的候选紧凑写入输出。
static int crush_choose_firstn(const struct crush_map *map,
			       struct crush_work *work,
			       const struct crush_bucket *bucket,
			       const __u32 *weight, int weight_max,
			       int x, int numrep, int type,
			       int *out, int outpos,
			       int out_size,
			       unsigned int tries,
			       unsigned int recurse_tries,
			       unsigned int local_retries,
			       unsigned int local_fallback_retries,
			       int recurse_to_leaf,
			       unsigned int vary_r,
			       unsigned int stable,
			       int *out2,
			       int parent_r,
                               const struct crush_choose_arg *choose_args)
{
	int rep;
	unsigned int ftotal, flocal;
	int retry_descent, retry_bucket, skip_rep;
	const struct crush_bucket *in = bucket;
	int r;
	int i;
	int item = 0;
	int itemtype;
	int collide, reject;
	// 剩余容量由调用方截定，递归时 outpos 之前可能已有设备。
	int count = out_size;

	dprintk("CHOOSE%s bucket %d x %d outpos %d numrep %d tries %d \
recurse_tries %d local_retries %d local_fallback_retries %d \
parent_r %d stable %d\n",
		recurse_to_leaf ? "_LEAF" : "",
		bucket->id, x, outpos, numrep,
		tries, recurse_tries, local_retries, local_fallback_retries,
		parent_r, stable);

	// 稳定模式让各故障域内部都从序号零试起，写入位置仍由 outpos 决定。
	for (rep = stable ? 0 : outpos; rep < numrep && count > 0 ; rep++) {
		/* keep trying until we get a non-out, non-colliding item */
		// 总失败次数只在切换副本时重置，重新从起始桶下降仍沿用它。
		ftotal = 0;
		skip_rep = 0;
		do {
			retry_descent = 0;
			// 整次下降重试会丢弃中途选到的子桶。
			in = bucket;              /* initial bucket */

			/* choose through intervening buckets */
			// 局部失败次数在这次下降中累计，进入下一层时不清零。
			flocal = 0;
			do {
				collide = 0;
				retry_bucket = 0;
				// 子选择继承父层偏移，再叠加本副本迄今的失败次数。
				r = rep + parent_r;
				/* r' = r + f_total */
				r += ftotal;

				/* bucket choose */
				// 空桶无法抽取，走与候选被拒相同的重试判断。
				if (in->size == 0) {
					reject = 1;
					goto reject;
				}
				// 启用回退且局部失败达到半桶并超过配置值时，改用排列逐项尝试。
				if (local_fallback_retries > 0 &&
				    flocal >= (in->size>>1) &&
				    flocal > local_fallback_retries)
					// 负桶号按负一减桶号换算成工作区下标。
					item = bucket_perm_choose(
						in, work->work[-1-in->id],
						x, r);
				else
					// 常规选择按当前桶取覆盖参数，位置权重跟随下一个可写槽位。
					item = crush_bucket_choose(
						in, work->work[-1-in->id],
						x, r,
                                                (choose_args ? &choose_args[-1-in->id] : 0),
                                                outpos);
				// 超出设备编号上界时直接放弃本副本，不消耗更多尝试。
				if (item >= map->max_devices) {
					dprintk("   bad item %d\n", item);
					skip_rep = 1;
					break;
				}

				/* desired type? */
				// 负编号指向拓扑中已存在的桶，非负编号的设备类型固定为零。
				if (item < 0)
					itemtype = map->buckets[-1-item]->type;
				else
					itemtype = 0;
				dprintk("  item %d type %d\n", item, itemtype);

				/* keep going? */
				// 未到指定故障域层级时需继续沿当前路径下降。
				if (itemtype != type) {
					// 已到设备或桶下标不可用时，无法再往下找目标类型。
					if (item >= 0 ||
					    (-1-item) >= map->max_buckets) {
						dprintk("   bad item type %d\n", type);
						skip_rep = 1;
						break;
					}
					// 进入子桶不算失败，保持当前 r 继续选择。
					in = map->buckets[-1-item];
					retry_bucket = 1;
					continue;
				}

				/* collision? */
				// 仅与本次调用已写入的前缀去重，避免重复使用同一故障域。
				for (i = 0; i < outpos; i++) {
					if (out[i] == item) {
						collide = 1;
						break;
					}
				}

				reject = 0;
				// CHOOSELEAF 先确认故障域不冲突，再为它寻找实际设备。
				if (!collide && recurse_to_leaf) {
					// 选到桶时还需向下选一个类型为零的成员。
					if (item < 0) {
						int sub_r;
						// 非零 vary_r 指定保留父层 r 的哪些高位，关闭时子层偏移为零。
						if (vary_r)
							sub_r = r >> (vary_r-1);
						else
							sub_r = 0;
						// 子调用只需新增一个叶子，返回位置未前进就拒绝整个候选域。
						if (crush_choose_firstn(
							    map,
							    work,
							    map->buckets[-1-item],
							    weight, weight_max,
							    x, stable ? 1 : outpos+1, 0,
							    out2, outpos, count,
							    recurse_tries, 0,
							    local_retries,
							    local_fallback_retries,
							    0,
							    vary_r,
							    stable,
							    NULL,
							    sub_r,
                                                            choose_args) <= outpos)
							/* didn't get leaf */
							reject = 1;
					} else {
						/* we already have a leaf! */
						// 已直接选到设备时先写叶子槽，是否计入结果仍取决于权重检查。
						out2[outpos] = item;
		                        }
				}

				// 碰撞或子级失败已足以重试，无需再查设备权重。
				if (!reject && !collide) {
					/* out? */
					// 只有设备编号能索引权重表，桶内叶子由递归层检查。
					if (itemtype == 0)
						reject = is_out(map, weight,
								weight_max,
								item, x);
				}

reject:
				// 空桶、权重拒绝、找不到叶子和重复命中都计入两级失败次数。
				if (reject || collide) {
					ftotal++;
					flocal++;

					// 重复命中优先在原桶重抽，局部重试先于总次数判断。
					if (collide && flocal <= local_retries)
						/* retry locally a few times */
						retry_bucket = 1;
					// 回退开启时，非碰撞失败也可留在本桶重试，是否改用排列由下一次抽取判断。
					else if (local_fallback_retries > 0 &&
						 flocal <= in->size + local_fallback_retries)
						/* exhaustive bucket search */
						retry_bucket = 1;
					// 局部机会耗尽后，仍有总预算才重新从起始桶选路径。
					else if (ftotal < tries)
						/* then retry descent */
						retry_descent = 1;
					else
						/* else give up */
						// 所有重试条件都不成立时放弃本副本。
						skip_rep = 1;
					dprintk("  reject %d  collide %d  "
						"ftotal %u  flocal %u\n",
						reject, collide, ftotal,
						flocal);
				}
			} while (retry_bucket);
		} while (retry_descent);

		// 跳过失败序号但保留写入位置，下一次成功会填补此处。
		if (skip_rep) {
			dprintk("skip rep\n");
			continue;
		}

		dprintk("CHOOSE got %d\n", item);
		// 接受候选后才同时推进输出位置并消耗一个容量单位。
		out[outpos] = item;
		outpos++;
		count--;
#ifndef __KERNEL__
		if (map->choose_tries && ftotal <= map->choose_total_tries)
			map->choose_tries[ftotal]++;
#endif
	}

	dprintk("CHOOSE returns %d\n", outpos);
	// 返回下一个可写下标，递归调用方据此判断有无新增叶子。
	return outpos;
}


/**
 * crush_choose_indep: alternative breadth-first positionally stable mapping
 *
 */
// INDEP 按轮次补齐固定位置，某个位置失败不会使后面的分片前移。
static void crush_choose_indep(const struct crush_map *map,
			       struct crush_work *work,
			       const struct crush_bucket *bucket,
			       const __u32 *weight, int weight_max,
			       int x, int left, int numrep, int type,
			       int *out, int outpos,
			       unsigned int tries,
			       unsigned int recurse_tries,
			       int recurse_to_leaf,
			       int *out2,
			       int parent_r,
                               const struct crush_choose_arg *choose_args)
{
	const struct crush_bucket *in = bucket;
	// 固定本次负责的右边界，left 随着位置确定而递减。
	int endpos = outpos + left;
	int rep;
	unsigned int ftotal;
	int r;
	int i;
	int item = 0;
	int itemtype;
	int collide;

	dprintk("CHOOSE%s INDEP bucket %d x %d outpos %d numrep %d\n", recurse_to_leaf ? "_LEAF" : "",
		bucket->id, x, outpos, numrep);

	/* initially my result is undefined */
	// 只初始化本次负责的区间，递归补单个叶子时保留其他槽位。
	for (rep = outpos; rep < endpos; rep++) {
		out[rep] = CRUSH_ITEM_UNDEF;
		// 若提供叶子数组，也把对应位置标成尚未决定。
		if (out2)
			out2[rep] = CRUSH_ITEM_UNDEF;
	}

	// 每轮给所有待定位置一次机会，填完或达到轮数上限即停止。
	for (ftotal = 0; left > 0 && ftotal < tries; ftotal++) {
#ifdef DEBUG_INDEP
		if (out2 && ftotal) {
			dprintk("%u %d a: ", ftotal, left);
			for (rep = outpos; rep < endpos; rep++) {
				dprintk(" %d", out[rep]);
			}
			dprintk("\n");
			dprintk("%u %d b: ", ftotal, left);
			for (rep = outpos; rep < endpos; rep++) {
				dprintk(" %d", out2[rep]);
			}
			dprintk("\n");
		}
#endif
		// 先前确定的成员和已终止的空位都不再改选。
		for (rep = outpos; rep < endpos; rep++) {
			if (out[rep] != CRUSH_ITEM_UNDEF)
				continue;

			// 每个待定位置都从本次调用的起始桶重新下降。
			in = bucket;  /* initial bucket */

			/* choose through intervening buckets */
			for (;;) {
				/* note: we base the choice on the position
				 * even in the nested call.  that means that
				 * if the first layer chooses the same bucket
				 * in a different position, we will tend to
				 * choose a different item in that bucket.
				 * this will involve more devices in data
				 * movement and tend to distribute the load.
				 */
				// 递归保留原分片位置，再叠加父层选择序号。
				r = rep + parent_r;

				/* be careful */
				// 等权桶大小是副本数的整数倍时多跨一位，避免只在排列的固定余数类中重试。
				if (in->alg == CRUSH_BUCKET_UNIFORM &&
				    in->size % numrep == 0)
					/* r'=r+(n+1)*f_total */
					r += (numrep+1) * ftotal;
				else
					/* r' = r + n*f_total */
					// 一般按请求的副本数跨轮推进，即使实际可写区间更短。
					r += numrep * ftotal;

				/* bucket choose */
				// 空桶只结束本轮下降，该位置仍可在下轮重选。
				if (in->size == 0) {
					dprintk("   empty bucket\n");
					break;
				}

				// 当前桶决定覆盖参数，传给位置权重的是区间起点 outpos。
				item = crush_bucket_choose(
					in, work->work[-1-in->id],
					x, r,
                                        (choose_args ? &choose_args[-1-in->id] : 0),
                                        outpos);
				// 设备越界时把该槽及对应叶子定为缺失，从待定数中扣除。
				if (item >= map->max_devices) {
					dprintk("   bad item %d\n", item);
					out[rep] = CRUSH_ITEM_NONE;
					if (out2)
						out2[rep] = CRUSH_ITEM_NONE;
					left--;
					break;
				}

				/* desired type? */
				// 按负编号查桶类型，设备则直接归为零类。
				if (item < 0)
					itemtype = map->buckets[-1-item]->type;
				else
					itemtype = 0;
				dprintk("  item %d type %d\n", item, itemtype);

				/* keep going? */
				// 尚未达到目标层级时检查能否继续下降。
				if (itemtype != type) {
					// 路径过早止于设备或无法索引子桶时，固定空位并停止重试该槽。
					if (item >= 0 ||
					    (-1-item) >= map->max_buckets) {
						dprintk("   bad item type %d\n", type);
						out[rep] = CRUSH_ITEM_NONE;
						if (out2)
							out2[rep] =
								CRUSH_ITEM_NONE;
						left--;
						break;
					}
					// 沿中间桶继续，本轮和分片位置均不变。
					in = map->buckets[-1-item];
					continue;
				}

				/* collision? */
				collide = 0;
				// 之前的轮次可能先填了后面的槽，所以必须在整个区间查重。
				for (i = outpos; i < endpos; i++) {
					if (out[i] == item) {
						collide = 1;
						break;
					}
				}
				// 冲突只结束本次尝试，保留待定标记供下轮处理。
				if (collide)
					break;

				// CHOOSELEAF 必须先给这个位置找到叶子才能确认故障域。
				if (recurse_to_leaf) {
					if (item < 0) {
						// 仅重选 rep 这一个位置，沿用外层副本数计算跨轮步长。
						crush_choose_indep(
							map,
							work,
							map->buckets[-1-item],
							weight, weight_max,
							x, 1, numrep, 0,
							out2, rep,
							recurse_tries, 0,
							0, NULL, r, choose_args);
						// 子层没有结果时不提交父层候选，下轮还可换域。
						if (out2 && out2[rep] == CRUSH_ITEM_NONE) {
							/* placed nothing; no leaf */
							break;
						}
					} else if (out2) {
						/* we already have a leaf! */
						// 已是设备时直接记录叶子，随后仍要检查设备权重。
						out2[rep] = item;
					}
				}

				/* out? */
				// 设备被排除时停止本轮下降，交给外层轮次重试。
				if (itemtype == 0 &&
				    is_out(map, weight, weight_max, item, x))
					break;

				/* yay! */
				// 候选通过后锁定原位置，剩余待定数减少一个。
				out[rep] = item;
				left--;
				break;
			}
		}
	}
	// 把重试耗尽后仍未决定的内部标记转换为调用者可见的缺位。
	for (rep = outpos; rep < endpos; rep++) {
		if (out[rep] == CRUSH_ITEM_UNDEF) {
			out[rep] = CRUSH_ITEM_NONE;
		}
		// 叶子数组只清理 UNDEF，直接选到设备后若被权重拒绝，已写入的编号不会在这里清除。
		if (out2 && out2[rep] == CRUSH_ITEM_UNDEF) {
			out2[rep] = CRUSH_ITEM_NONE;
		}
	}
#ifndef __KERNEL__
	if (map->choose_tries && ftotal <= map->choose_total_tries)
		map->choose_tries[ftotal]++;
#endif
#ifdef DEBUG_INDEP
	if (out2) {
		dprintk("%u %d a: ", ftotal, left);
		for (rep = outpos; rep < endpos; rep++) {
			dprintk(" %d", out[rep]);
		}
		dprintk("\n");
		dprintk("%u %d b: ", ftotal, left);
		for (rep = outpos; rep < endpos; rep++) {
			dprintk(" %d", out2[rep]);
		}
		dprintk("\n");
	}
#endif
}

// 常规规则逐步推进工作集，当前选择可以重试，但不能回到已完成的上一个选择步骤。
static int crush_do_rule_no_retry(
	const struct crush_map *map,
	int ruleno, int x, int *result, int result_max,
	const __u32 *weight, int weight_max,
	void *cwin, const struct crush_choose_arg *choose_args)
{
	int result_len;
	struct crush_work *cw = cwin;
	// 越过按桶分配的工作区，后面连续放置三个各有 result_max 项的整数数组。
	int *a = (int *)((char *)cw + map->working_size);
	int *b = a + result_max;
	int *c = b + result_max;
	// 前两个数组轮换作输入和输出，第三个数组单独暂存叶子。
	int *w = a;
	int *o = b;
	int recurse_to_leaf;
	int wsize = 0;
	int osize;
	int *tmp;
	const struct crush_rule *rule;
	__u32 step;
	int i, j;
	int numrep;
	int out_size;
	/*
	 * the original choose_total_tries value was off by one (it
	 * counted "retries" and not "tries").  add one.
	 */
	// 图中的历史配置只统计重试，换成总尝试次数时需计入首次下降。
	int choose_tries = map->choose_total_tries + 1;
	// 零表示尚未由规则显式指定叶子尝试次数。
	int choose_leaf_tries = 0;
	/*
	 * the local tries values were counted as "retries", though,
	 * and need no adjustment
	 */
	// 局部配置本来就限制重试次数，直接沿用图中的两个阈值。
	int choose_local_retries = map->choose_local_tries;
	int choose_local_fallback_retries = map->choose_local_fallback_tries;

	// 父层偏移的传递方式和递归起始序号可由后面的规则步骤覆盖。
	int vary_r = map->chooseleaf_vary_r;
	int stable = map->chooseleaf_stable;

	// 无符号比较同时拒绝负规则号和越界规则号。
	if ((__u32)ruleno >= map->max_rules) {
		dprintk(" bad ruleno %d\n", ruleno);
		return 0;
	}

	rule = map->rules[ruleno];
	// 只有 EMIT 能增加对外可见的结果长度。
	result_len = 0;

	// 每步重新判断选择方式，前面设置的各项重试参数则持续生效。
	for (step = 0; step < rule->len; step++) {
		int firstn = 0;
		const struct crush_rule_step *curstep = &rule->steps[step];

		switch (curstep->op) {
		case CRUSH_RULE_TAKE:
			// TAKE 接受范围内的设备或确实存在的桶，非法参数不会替换当前工作集。
			if ((curstep->arg1 >= 0 &&
			     curstep->arg1 < map->max_devices) ||
			    (-1-curstep->arg1 >= 0 &&
			     -1-curstep->arg1 < map->max_buckets &&
			     map->buckets[-1-curstep->arg1])) {
				// 有效起点覆盖旧工作集，后续选择只从这一项开始。
				w[0] = curstep->arg1;
				wsize = 1;
			} else {
				dprintk(" bad take value %d\n", curstep->arg1);
			}
			break;

		case CRUSH_RULE_SET_CHOOSE_TRIES:
			// 正数直接设定 INDEP 的轮数上限，FIRSTN 仅在局部重试结束后才检查此值。
			if (curstep->arg1 > 0)
				choose_tries = curstep->arg1;
			break;

		case CRUSH_RULE_SET_CHOOSELEAF_TRIES:
			// 只接受正数覆盖递归找叶子的预算。
			if (curstep->arg1 > 0)
				choose_leaf_tries = curstep->arg1;
			break;

		case CRUSH_RULE_SET_CHOOSE_LOCAL_TRIES:
			// 零只关闭碰撞专用的重试分支，启用回退时仍可在原桶重抽。
			if (curstep->arg1 >= 0)
				choose_local_retries = curstep->arg1;
			break;

		case CRUSH_RULE_SET_CHOOSE_LOCAL_FALLBACK_TRIES:
			// 允许用零关闭排列回退，负数不改变现有设置。
			if (curstep->arg1 >= 0)
				choose_local_fallback_retries = curstep->arg1;
			break;

		case CRUSH_RULE_SET_CHOOSELEAF_VARY_R:
			// 非负参数覆盖子层偏移规则，零使子层不继承父层 r。
			if (curstep->arg1 >= 0)
				vary_r = curstep->arg1;
			break;

		case CRUSH_RULE_SET_CHOOSELEAF_STABLE:
			// 零恢复按输出位置起算，正值让递归从零起算。
			if (curstep->arg1 >= 0)
				stable = curstep->arg1;
			break;

		case CRUSH_RULE_CHOOSELEAF_FIRSTN:
		case CRUSH_RULE_CHOOSE_FIRSTN:
			// FIRSTN 设置紧凑输出标志后与 INDEP 共用工作集遍历。
			firstn = 1;
			/* fall through */
		case CRUSH_RULE_CHOOSELEAF_INDEP:
		case CRUSH_RULE_CHOOSE_INDEP:
			// 没有起点时本步不会产生输出。
			if (wsize == 0)
				break;

			// 是否递归找设备由操作码决定，与结果是否保留空位分别判断。
			recurse_to_leaf =
				curstep->op ==
				 CRUSH_RULE_CHOOSELEAF_FIRSTN ||
				curstep->op ==
				CRUSH_RULE_CHOOSELEAF_INDEP;

			/* reset output */
			// 这一轮从空输出开始，依次拼接各输入桶的选择结果。
			osize = 0;

			// 每个输入桶分别展开同样数量的目标成员。
			for (i = 0; i < wsize; i++) {
				int bno;
				numrep = curstep->arg1;
				// 零表示请求全部容量，负值表示在总容量基础上扣减。
				if (numrep <= 0) {
					numrep += result_max;
					// 扣减后没有配额就跳过该桶。
					if (numrep <= 0)
						continue;
				}
				// 每个桶从自己输出片段的零位置开始去重。
				j = 0;
				/* make sure bucket id is valid */
				bno = -1 - w[i];
				// 上一步的空位或设备不能再作为桶展开。
				if (bno < 0 || bno >= map->max_buckets) {
					// w[i] is probably CRUSH_ITEM_NONE
					dprintk("  bad w[i] %d\n", w[i]);
					continue;
				}
				if (firstn) {
					int recurse_tries;
					// FIRSTN 优先使用规则指定的叶子尝试次数。
					if (choose_leaf_tries)
						recurse_tries =
							choose_leaf_tries;
					// 单次下降模式让找不到设备的故障域尽快交回外层重选。
					else if (map->chooseleaf_descend_once)
						recurse_tries = 1;
					else
						// 未单独限制时递归沿用外层总预算。
						recurse_tries = choose_tries;
					// 只把成功数加到已用长度，域和叶子数组从相同偏移开始写入。
					osize += crush_choose_firstn(
						map,
						cw,
						map->buckets[bno],
						weight, weight_max,
						x, numrep,
						curstep->arg2,
						o+osize, j,
						result_max-osize,
						choose_tries,
						recurse_tries,
						choose_local_retries,
						choose_local_fallback_retries,
						recurse_to_leaf,
						vary_r,
						stable,
						c+osize,
						0,
						choose_args);
				} else {
					// INDEP 先按剩余容量截短本桶要保留的位置数。
					out_size = ((numrep < (result_max-osize)) ?
						    numrep : (result_max-osize));
					// 保留原请求数用于计算重试步长，叶子预算未指定时仅试一次。
					crush_choose_indep(
						map,
						cw,
						map->buckets[bno],
						weight, weight_max,
						x, out_size, numrep,
						curstep->arg2,
						o+osize, j,
						choose_tries,
						choose_leaf_tries ?
						   choose_leaf_tries : 1,
						recurse_to_leaf,
						c+osize,
						0,
						choose_args);
					// 即使某些槽最终为 NONE，也要给下一个桶留出完整偏移。
					osize += out_size;
				}
			}

			// CHOOSELEAF 的下一步需要实际设备，覆盖掉仅用于去重的故障域编号。
			if (recurse_to_leaf)
				/* copy final _leaf_ values to output set */
				memcpy(o, c, osize*sizeof(*o));

			/* swap o and w arrays */
			// 交换读写数组让本步输出成为下一步输入，避免再复制整个工作集。
			tmp = o;
			o = w;
			w = tmp;
			wsize = osize;
			break;


		case CRUSH_RULE_EMIT:
			// 追加到已有结果之后，达到调用者容量就截断。
			for (i = 0; i < wsize && result_len < result_max; i++) {
				result[result_len] = w[i];
				result_len++;
			}
			// 发射后清空工作集，已写入的结果保留给后续块继续追加。
			wsize = 0;
			break;

		// 未识别的操作不改变工作集，继续解释下一步。
		default:
			dprintk(" unknown op %d at step %d\n",
				curstep->op, step);
			break;
		}
	}

	// 返回已发射的槽数，其中可能包含 INDEP 的缺位。
	return result_len;
}

/// invariant through crush_msr_do_rule invocation
// 同一次 MSR 映射的各层递归共享这些只读输入。
struct crush_msr_input {
	// 从调用方提供的拓扑查找桶及其成员。
	const struct crush_map *map;
	// 当前规则同时决定选择层级和最终输出顺序。
	const struct crush_rule *rule;

	// 输出容量以槽为单位，也是选择数为零时采用的展开宽度。
	const unsigned result_max;

	// 权重数组的元素数限定可查的设备编号。
	const unsigned weight_len;
	// 按设备编号读取的外部权重用于判断叶子是否被排除。
	const __u32 *weights;

	// 各轮共用同一放置种子，重试只改变选择序号。
	const int map_input;
	// 可空的逐桶参数表按负一减桶编号索引。
	const struct crush_choose_arg *choose_args;

	// 每个块从根重新下降的总轮数上限，包含首轮。
	const unsigned msr_descents;
	// 每轮每个分组寻找无冲突候选的尝试上限。
	const unsigned msr_collision_tries;
};

/// encapsulates work space, invariant within an EMIT block
// 一个 TAKE 到 EMIT 块内的各轮下降共用选择记录。
struct crush_msr_workspace {
	// 第一个选择步骤的规则下标，也是记录数组的行号原点。
	const unsigned start_stepno;
	// EMIT 所在下标作为选择步骤的右开边界。
	const unsigned end_stepno;

	// 每行按完整输出容量分配，可直接用全局逻辑位置索引。
	const unsigned result_len;

	// 引用已初始化的桶工作区，桶内排列仍会随选择更新。
	const struct crush_work *crush_work;

	// step_vecs has shape int[end_stepno - start_stepno][result_len]
	// 每行记录一个选择层级，各分组在该行占用独立的连续区间。
	int **step_vecs;
};

/**
 * crush_msr_output
 *
 * Encapsulates output space.  Successive results through a crush_msr_do_rule
 * invocation are placed into *out.
 */
// 跨块累计已经写给调用者的 MSR 结果。
struct crush_msr_output {
	// 调用者提供的槽位总数，用于检查写入边界。
	const unsigned result_len;
	// 只计成功写入的项，紧凑输出时也指向下一写入位置。
	unsigned returned_so_far;
	// 借用调用者的数组，未填位置预置为 NONE。
	int *out;
};

/**
 * crush_msr_scan_config_steps
 *
 * Scans possibly empty sequence of CRUSH_RULE_SET_MSR_*_TRIES
 * steps at the start of the rule.  Returns index of next step.
 * Populates *msr_descents and *msr_collision_tries (if non-null) with
 * last matching rule.
 * @steps: steps to scan
 * @step_len: length of steps
 * @msr_descents: out param for CRUSH_RULE_SET_MSR_DESCENTS
 * @msr_collision_tries: out param for CRUSH_RULE_SET_MSR_COLLISION_TRIES
 */
// 读取规则开头连续的 MSR 参数，返回尚未消费的第一步。
static unsigned crush_msr_scan_config_steps(
	const struct crush_rule_step *steps,
	unsigned step_len,
	unsigned *msr_descents,
	unsigned *msr_collision_tries)
{
	unsigned stepno = 0;
	// 按顺序覆盖同类参数，最后一次设置生效。
	for (; stepno < step_len; ++stepno) {
		const struct crush_rule_step *step = &steps[stepno];
		switch (step->op) {
		case CRUSH_RULE_SET_MSR_DESCENTS:
			// 只计算工作区大小时传入空指针，无需保存下降轮数。
			if (msr_descents) *msr_descents = step->arg1;
			break;
		case CRUSH_RULE_SET_MSR_COLLISION_TRIES:
			// 执行规则时用此值替换图中的局部碰撞预算。
			if (msr_collision_tries) *msr_collision_tries = step->arg1;
			break;
		default:
			// 首个非配置步骤留给块扫描器检查。
			return stepno;
		}
	}
	// 全部都是配置时返回规则末尾，不再进入块循环。
	return stepno;
}

/// clear workspace represented by *ws
// 新块开始时清除旧块选择记录，同一块重试期间保留记录。
static void crush_msr_clear_workspace(
	struct crush_msr_workspace *ws)
{
	// 仅清理当前块实际使用的选择层级。
	for (unsigned stepno = ws->start_stepno; stepno < ws->end_stepno;
	     ++stepno) {
		// 每层所有槽都要重置，防止旧编号被误判为已占用。
		for (unsigned i = 0; i < ws->result_len; ++i) {
			ws->step_vecs[stepno - ws->start_stepno][i] =
				CRUSH_ITEM_UNDEF;
		}
	}
}

/**
 * crush_msr_scan_next
 *
 * Validates an EMIT block of the form (TAKE CHOOSE_MSR* EMIT)
 * If sequence is valid, populates total_children with the width
 * of the mapping from the choose steps and next_emit with the
 * index of the next EMIT step.
 *
 * @rule: rule to scan
 * @result_max: max number of results to return
 * @stepno: points at step at which to begin scanning, must be CRUSH_RULE_TAKE
 * @total_children: output param for total fanout of EMIT block
 * @next_emit: output param for ending EMIT step
 * @return 0 if valid, -1 if there were validation errors
 */
// 校验单个块的指令顺序，按需计算理论叶子数和结束位置。
static int crush_msr_scan_next(
	const struct crush_rule *rule,
	unsigned result_max,
	unsigned stepno,
	unsigned *total_children,
	unsigned *next_emit)
{
	// 最短的块也要容得下 TAKE 和 EMIT。
	if (stepno + 1 >= rule->len) {
		dprintk("stepno too large\n");
		return -1;
	}
	// 块首必须明确指定起点，配置指令不能夹在块之间。
	if (rule->steps[stepno].op != CRUSH_RULE_TAKE) {
		dprintk("first rule not CRUSH_RULE_TAKE\n");
		return -1;
	}
	++stepno;

	// 以一个起点为基数，后续每层按选择数倍增。
	if (total_children) *total_children = 1;
	// 从 TAKE 后一项开始扫描，遇到第一个 EMIT 即止。
	for (; stepno < rule->len; ++stepno) {
		const struct crush_rule_step *curstep =
			&(rule->steps[stepno]);
		if (curstep->op == CRUSH_RULE_EMIT) {
			break;
		}
		// 块内不能混入普通 CHOOSE 或其他配置步骤。
		if (rule->steps[stepno].op != CRUSH_RULE_CHOOSE_MSR) {
			dprintk("found non-choose non-emit step %d\n", stepno);
			return -1;
		}
		// 仅执行映射时需要展开宽度，估算工作区时可以略过乘积。
		if (total_children) {
			// 选择数零按整个结果容量展开，暂不截断理论宽度。
			*total_children *= curstep->arg1 ? curstep->arg1
				: result_max;
		}
	}
	// 到达规则末尾仍无 EMIT 时无法确定块边界。
	if (stepno >= rule->len) {
		dprintk("did not find emit\n");
		return -1;
	}
	// 返回 EMIT 自身的位置，下一块须再向后移动一步。
	if (next_emit) {
		*next_emit = stepno;
	}
	return 0;
}

/**
 * crush_msr_scan_rule
 *
 * MSR rules must have the form:
 * 1) Possibly empty sequence of CRUSH_RULE_SET_MSR_.*_TRIES steps
 * 2) A sequence of EMIT blocks of the form
 *   (TAKE CHOOSE_MSR* EMIT)*
 *
 * crush_msr_scan_rule validates that the form obeys the above form and
 * populates max_steps with the length of the longest sequence of CHOOSE_MSR
 * steps.
 *
 * crush_msr_scan_rule replicates the scan behavior of crush_msr_do_rule.
 *
 * @rule: rule to scan
 * @result_max: max number of results to return
 * @max_steps: length of longest string of choosemsr steps
 * @return 0 if valid, -1 otherwise
 */
// 逐块扫描规则，用最长的选择序列确定可复用的工作区行数。
static int crush_msr_scan_rule(
	const struct crush_rule *rule,
	unsigned result_max,
	unsigned *max_steps)
{
	// 尚未确认任何完整块时需要的选择行数为零。
	if (max_steps) *max_steps = 0;
	// 跳过配置前缀，不改动执行时的预算。
	unsigned next_stepno = crush_msr_scan_config_steps(
		rule->steps,
		rule->len,
		NULL, NULL);
	// 只要还有未消费的步骤，就必须能识别出下一个完整块。
	while (next_stepno < rule->len) {
		unsigned next_emit_stepno;
		// 仅请求块尾位置，计算行数不需要叶子总量。
		int r = crush_msr_scan_next(
			rule, result_max, next_stepno,
			NULL, &next_emit_stepno);
		// 出错时保留此前完整块的最大值供工作区估算使用。
		if (r < 0) return r;

		if (max_steps) {
			// 从块长中扣掉 TAKE 和 EMIT，只为选择步骤留行。
			*max_steps = MAX(
				*max_steps,
				next_emit_stepno - (next_stepno + 1));
		}
		// 越过本块结束标记，再核对下一个起点。
		next_stepno = next_emit_stepno + 1;
	}
	return 0;
}

/// Returns true if all leaf slots in [start, end) are mapped
// 按逻辑分片位置检查这段叶子是否全部选定。
static int crush_msr_leaf_vec_populated(
	const struct crush_msr_workspace *workspace,
	const unsigned start, const unsigned end)
{
	// 调用方必须提供非空且不越界的区间，并至少有一行选择记录。
	BUG_ON(start >= end);
	BUG_ON(end > workspace->result_len);
	BUG_ON(workspace->end_stepno <= workspace->start_stepno);
	// we check the last step vector here because output
	// won't be ordered by index for FIRSTN rules
	// 取末层记录核对逻辑位置，FIRSTN 的最终数组已按成功顺序压紧。
	int *leaf_vec = workspace->step_vecs[
	  workspace->end_stepno - workspace->start_stepno - 1];
	// 任一槽仍待定就要允许该组再次下降。
	for (unsigned i = start; i < end; ++i) {
		if (leaf_vec[i] == CRUSH_ITEM_UNDEF) {
			return 0;
		}
	}
	return 1;
}

/// Returns try value to pass to crush based on index, tries, and local_tries
// 把下降轮次、当前父区间内的组号和局部碰撞次数组合成桶选择序号。
static unsigned crush_msr_get_retry_value(
	const unsigned result_max,
	const unsigned index,
	const unsigned msr_descents,
	const unsigned msr_collision_tries)
{
	// 每轮按结果容量错开位置编号，传入的是当前轮次和组号。
	const unsigned total_index = (msr_descents * result_max) + index;
	// 左移十六位后叠加局部尝试序号，碰撞时只改变后一项。
	return (total_index << 16) + msr_collision_tries;
}

/**
 * crush_msr_descend
 *
 * Descend recursively from bucket until we either hit a leaf or an
 * interior node of type type.
 * @input: crush input information
 * @workspace: struct with working space
 * @bucket: bucket from which to descend
 * @type: target node type
 * @tryno: top level try number, incremented with each call into crush_msr_choose
 *         from crush_msr_do_rule
 * @local_tryno: local collision try number, incremented with each call into
 *               crush_msr_descend from crush_msr_choose after collision
 * @index: mapping index
 */
// 沿当前桶逐级选择，遇到设备或指定类型的桶即返回。
static int crush_msr_descend(
	const struct crush_msr_input *input,
	const struct crush_msr_workspace *workspace,
	const struct crush_bucket *bucket,
	const int type,
	const unsigned tryno,
	const unsigned local_tryno,
	const unsigned index)
{
	dprintk(" crush_msr_descend type %d tryno %d local_tryno %d index %d\n",
		type, tryno, local_tryno, index);
	// 中间层沿用同一轮次和组号，只有所在桶及其参数发生变化。
	while (1) {
		// 取当前桶自己的排列缓存和可选覆盖参数，组号同时用作权重位置。
		const int child_bucket_candidate = crush_bucket_choose(
			bucket,
			workspace->crush_work->work[-1 - bucket->id],
			input->map_input,
			// 用本次下降及碰撞尝试序号计算 r，不改变放置种子。
			crush_msr_get_retry_value(
				input->result_max,
				index, tryno, local_tryno),
			(input->choose_args ?
			 &(input->choose_args[-1 - bucket->id]) : 0),
			index);

		// 设备没有下一层，规则要求中间桶时依赖拓扑能先到达该类型。
		if (child_bucket_candidate >= 0) {
			return child_bucket_candidate;
		}

		// 负编号换算成桶下标后才能检查目标层级。
		bucket = input->map->buckets[-1 - child_bucket_candidate];
		// 到达目标桶就交回上层判重，否则继续穿过中间层。
		if (bucket->type == type) {
			return child_bucket_candidate;
		}
	}
}

/**
 * crush_msr_valid_candidate
 *
 * Checks whether candidate is a valid choice given buckets already
 * mapped for step stepno.
 *
 * If candidate has already been mapped for a position in
 * [include_start, include_end), candidate is valid.
 *
 * Else, if candidate has already been mapped for a position in
 * [exclude_start, exclude_end), candidate is invalid.
 *
 * Otherwise, candidate is valid.
 *
 * @stepno: step to check
 * @exclude_start: start of exclusion range
 * @exclude_end: end of exlusion range
 * @include_start: start of inclusion range
 * @include_end: end of inclusion range
 * @candidate: bucket to check
 *
 * Note, [exclude_start, exclude_end) must contain [include_start, include_end).
 */
// 同层候选可以被本组复用，但不能同时分给同一父范围内的其他组。
static int crush_msr_valid_candidate(
	const struct crush_msr_workspace *workspace,
	unsigned stepno,
	unsigned exclude_start,
	unsigned exclude_end,
	unsigned include_start,
	unsigned include_end,
	int candidate)
{
	// 步骤必须落在本块的选择行内。
	BUG_ON(stepno >= workspace->end_stepno);
	BUG_ON(stepno < workspace->start_stepno);

	// 判重范围和允许复用的分组都必须非空。
	BUG_ON(exclude_end <= exclude_start);
	BUG_ON(include_end <= include_start);

	// 本组必须完整包含在判重范围内。
	BUG_ON(exclude_start > include_start);
	BUG_ON(exclude_end < include_end);

	// 判重不能超过该层分配的槽数。
	BUG_ON(exclude_end > workspace->result_len);

	// 将规则中的绝对步号换算为当前块的相对行号。
	int *vec = workspace->step_vecs[stepno - workspace->start_stepno];
	// 在父范围内查找这个编号，其他层的选择不参与比较。
	for (unsigned i = exclude_start; i < exclude_end; ++i) {
		if (vec[i] == candidate) {
			// 先前为本组选过的故障域可继续用来补齐缺位。
			if (i >= include_start && i < include_end) {
				dprintk(" crush_msr_valid_candidate: "
					"candidate %d already chosen for "
					"stride\n",
					candidate);
				return 1;
			} else {
				dprintk(" crush_msr_valid_candidate: "
					"candidate %d collision\n",
					candidate);
				// 在兄弟组中命中则拒绝，调用方会换局部序号再试。
				return 0;
			}
		}
	}
	dprintk(" crush_msr_valid_candidate: candidate %d no collision\n",
		candidate);
	// 这一层尚未占用该候选，可以继续向下放置。
	return 1;
}

/**
 * crush_msr_push_used
 *
 * See crush_msr_choose for details, used to push bucket indicies onto collision
 * set for specified stride.  User is responsible for ensuring that
 * [stride_start, stride_end) never holds more than stride_end - stride_start
 * entries.
 * @workspace: holds working space information
 * @stepno: index of step
 * @stride_start: start of stride
 * @stride_end: one past end of stride
 * @candidate: element to add to set
 * @return 1 if added (not already present), 0 if not added due to already
 *           being present
 */
// 将本组选过的编号紧凑记录，返回值区分新占用和复用。
static int crush_msr_push_used(
	const struct crush_msr_workspace *workspace,
	unsigned stepno,
	unsigned stride_start,
	unsigned stride_end,
	int candidate)
{
	// 确认步骤可换算为本块中的一行。
	BUG_ON(stepno >= workspace->end_stepno);
	BUG_ON(stepno < workspace->start_stepno);

	// 非空分组必须完全落在该行容量内。
	BUG_ON(stride_end <= stride_start);
	BUG_ON(stride_end > workspace->result_len);
	int *vec = workspace->step_vecs[stepno - workspace->start_stepno];
	// 组内记录从左连续填充，遇到首个空位即可停止查找。
	for (unsigned i = stride_start; i < stride_end; ++i) {
		// 旧记录不重复压入，调用方也不能因本轮失败而撤销它。
		if (vec[i] == candidate) {
			return 0;
		} else if (vec[i] == CRUSH_ITEM_UNDEF) {
			// 记下新的占用，让后续兄弟组能发现碰撞。
			vec[i] = candidate;
			return 1;
		}
	}
	// 未填满叶子的分组应当还有记录空间，满组不应再次进入。
	BUG_ON("impossible");
	return 0;
}

/**
 * crush_msr_pop_used
 *
 * See crush_msr_choose for details, used to pop bucket indicies from collision
 * set for specified stride.  If an element is to be popped, crush_msr_pop_used
 * must be called prior to pushing another element.
 * @workspace: holds working space information
 * @stepno: index of step
 * @stride_start: start of stride
 * @stride_end: one past end of stride
 * @candidate: element to pop from set
 */
// 撤销本轮新占用却未产生叶子的候选，保留此前的成功记录。
static void crush_msr_pop_used(
	const struct crush_msr_workspace *workspace,
	unsigned stepno,
	unsigned stride_start,
	unsigned stride_end,
	int candidate)
{
	// 只允许撤销本块有效选择层上的记录。
	BUG_ON(stepno >= workspace->end_stepno);
	BUG_ON(stepno < workspace->start_stepno);

	// 反向搜索必须限定在原分组的非空区间内。
	BUG_ON(stride_end <= stride_start);
	BUG_ON(stride_end > workspace->result_len);
	int *vec = workspace->step_vecs[stepno - workspace->start_stepno];
	// 从右向左跳过空槽，首个已用槽应是最后一次追加的位置。
	for (unsigned i = stride_end; i > stride_start;) {
		--i;
		if (vec[i] != CRUSH_ITEM_UNDEF) {
			// 后续若又压入别的编号，直接弹出就会破坏判重记录。
			BUG_ON(vec[i] != candidate);
			// 恢复待定标记，让下一轮可以重新使用这个槽。
			vec[i] = CRUSH_ITEM_UNDEF;
			return;
		}
	}
	// 若没有找到已用槽，这里的字符串地址非空，与零比较不会触发断言。
	BUG_ON(0 == "impossible");
}

/**
 * crush_msr_emit_result
 *
 * Outputs mapping result from specified position.  Position in output
 * buffer depends on rule type -- FIRSTN outputs in output order, INDEP
 * outputs into specified position.
 * @output: output buffer
 * @rule_type: CRUSH_RULE_TYPE_MSR_FIRSTN or CRUSH_RULE_TYPE_MSR_INDEP
 * @position: mapping position
 * @result: mapping value to output
 */
// 按 MSR 规则类型把一个成功结果写入调用者的数组。
static void crush_msr_emit_result(
	struct crush_msr_output *output,
	int rule_type,
	unsigned position,
	int result)
{
	// 逻辑位置和累计成功数都不能超出数组容量。
	BUG_ON(position >= output->result_len);
	BUG_ON(output->returned_so_far >= output->result_len);
	// FIRSTN 按发现顺序追加，先前留下的逻辑空位不占输出空间。
	if (rule_type == CRUSH_RULE_TYPE_MSR_FIRSTN) {
		// 写入前核对下一空槽，写完同步推进成功计数。
		BUG_ON(output->out[output->returned_so_far] != CRUSH_ITEM_NONE);
		output->out[(output->returned_so_far)++] = result;
	} else {
		// INDEP 必须写回原分片位置，重试不得覆盖已有结果。
		BUG_ON(output->out[position] != CRUSH_ITEM_NONE);
		output->out[position] = result;
		// 成功数用于判断本块是否已满，与写入下标无关。
		++output->returned_so_far;
	}
	dprintk(" emit: %d, returned_so_far: %d\n",
		result, output->returned_so_far);
}

/**
 * crush_msr_choose
 *
 * Performs mapping for a single EMIT block containing CHOOSE steps
 * [current_stepno, end_stepno) into mapping indices [start_index, end_index).
 *
 * Like chooseleaf, crush_msr_choose is essentially depth-first -- it chooses
 * an item and all of the descendents under that item before moving to the
 * next item.  Each choose step in the block gets its own workspace for
 * collision detection.
 *
 * crush_msr_choose (and its recursive calls) will locally retry any bucket
 * selections that produce a collision (up to msr_collision_tries times), but
 * won't retry if it hits an out osd -- that's handled by calling back into
 * crush_msr_choose up to msr_descents times.
 *
 * @input: crush input information
 * @workspace: working space for this EMIT block
 * @output: crush mapping output buffer specification
 * @total_children: total number of children implied by the step sequence, may
 *                  be larger than end_index - start_index.
 * @start_index: start mapping index
 * @end_index: end mapping index
 * @current_stepno: first choose step
 * @end_stepno: one past last choose step, must be an EMIT
 * @tryno: try number, see crush_msr_do_rule
 */
// 深度优先完成本轮各组的放置，返回本次递归新增的叶子数。
static unsigned crush_msr_choose(
	const struct crush_msr_input *input,
	const struct crush_msr_workspace *workspace,
	struct crush_msr_output *output,
	const struct crush_bucket *bucket,
	const unsigned total_descendants,
	const unsigned start_index, const unsigned end_index,
	const unsigned current_stepno, const unsigned end_stepno,
	const unsigned tryno)
{
	dprintk("crush_msr_choose: bucket %d, start_index %d, end_index %d\n",
		bucket->id, start_index, end_index);

	// 递归入口应指向规则中的有效选择步骤。
	BUG_ON(current_stepno >= input->rule->len);
	const struct crush_rule_step *curstep =
		&(input->rule->steps[current_stepno]);
	// 只有 CHOOSE_MSR 才能用下面的分组和回溯方式执行。
	BUG_ON(curstep->op != CRUSH_RULE_CHOOSE_MSR);

	/* This call into crush_msr_choose is responsible, ultimately, for
	 * populating indices [start_index, end_index).  We do this by
	 * dividing that range into a set of strides specified in the
	 * step -- choosemsr 4 host would dictate that the range be divided
	 * into 4 strides.
	 *
	 * If the full rule is
	 *
	 * ...
	 * step take root
	 * step choosemsr 4 host
	 * step choosemsr 2 osd
	 * step emit
	 *
	 * total_descendants for the initial call would be 8 (4*2) with
	 * num_stride=4 (4 hosts) and stride_length = 2 (2 osds per host).
	 * For the recursive calls, total_descendants would be 2 (8 / 4),
	 * stride_length would be 1 and num_strides would be 2.
	 */

	// choosemsr 0 host should select result_max hosts
	// 本层选择数决定分几组，零按调用者要求的总槽数解释。
	const unsigned num_strides = curstep->arg1 ? curstep->arg1
		: input->result_max;

	// total_descendants is the product of the steps in the block
	// 理论后代数包含本层乘数，先整除得到每组宽度，再按实际容量裁剪。
	BUG_ON(total_descendants % num_strides != 0);
	const unsigned stride_length = total_descendants / num_strides;

	/* MSR steps like
	 *
	 * step choosemsr 4 host
	 *
	 * guarantee that the output mapping will be divided into at least
	 * 4 hosts, not exactly 4 hosts.  We achieve this by ensuring that
	 * the sets of hosts for each stride are disjoint -- a host selected
	 * for stride 0 will not be used for any other stride.
	 *
	 * However, a single stride might end up using more than one host.
	 * If an OSD on a host is marked out, crush_msr_choose will simply
	 * skip that index when it hits it.  crush_msr_do_rule will then
	 * call back into crush_msr_choose and eventually find another OSD
	 * either on the same host or on another one not already used in
	 * another stride. For this reason, a single stride may need to
	 * remember up to stride_length entries for collision detection
	 * purposes.
	 *
	 * Unfortunately, we only have stride_length entries to work with
	 * in workspace.  Thus, prior to returning from crush_msr_choose,
	 * we remove entries that didn't actually result in a mapping.  We
	 * use the following undo vector to achieve this -- any strides that
	 * didn't result in a successful mapping are set in undo to be undone
	 * immediately prior to returning.
	 *
	 * Why prior to returning and not immediately?  Selecting a bucket in
	 * a stride impacts subsequent choices as they may have collided.  In
	 * order to limit the impact of marking an OSD out, we treat it as
	 * collidable until the next pass.
	 */
	// 每组本轮至多新增一个需要撤销的候选，撤销前它仍参与判重。
	int undo[num_strides];
	// 初始化为无待撤销项，跳过的组不会影响已有选择。
	for (unsigned stride = 0; stride < num_strides; ++stride) {
		undo[stride] = CRUSH_ITEM_UNDEF;
	}

	dprintk("crush_msr_choose: bucket %d, start_index %d, "
		"end_index %d, stride_length %d\n",
		bucket->id, start_index, end_index, stride_length);

	// 仅累计本轮新填的叶子，旧成果由工作区保留。
	unsigned mapped = 0;
	unsigned stride_index = 0;
	// 在父区间内按理论组宽前进，组号从本层的零开始。
	for (unsigned stride_start = start_index;
	     stride_start < end_index;
	     stride_start += stride_length, ++stride_index) {
		// 最后一组可能只需要一部分叶子，不能跨出父区间。
		const unsigned stride_end =
		  MIN(stride_start + stride_length, end_index);

		// all descendants for this stride have been mapped already
		// 已填满的组不再抽取，避免新一轮改变成功位置。
		if (crush_msr_leaf_vec_populated(
		      workspace, stride_start, stride_end)) {
		  continue;
		}

		int found = 0;
		int child_bucket_candidate = 0; /* read only under found != 0 below */
		// 只在候选与兄弟组冲突时切换局部尝试序号。
		for (unsigned local_tryno = 0;
		     local_tryno < input->msr_collision_tries;
		     ++local_tryno) {
			// 从当前父桶找指定层级，本轮下降号不随局部碰撞改变。
			child_bucket_candidate = crush_msr_descend(
				input, workspace, bucket,
				curstep->arg2, tryno, local_tryno,
				stride_index);

			/* candidate is valid if:
			 * - we already chose it for this stride
			 * - it hasn't been chosen for any stride */
			// 用整个父区间判重，允许复用当前组以前选过的编号。
			if (crush_msr_valid_candidate(
				    workspace,
				    current_stepno,
				    // Collision on elements in [start_index, end_index)
				    start_index, end_index,
				    // ...unless in [stride_start, stride_end)
				    stride_start, stride_end,
				    child_bucket_candidate)) {
				// 首个不冲突的候选结束局部搜索，权重检查在之后进行。
				found = 1;
				break;
			}
		}

		/* failed to find non-colliding choice after msr_collision_tries
		 * attempts */
		// 没有可用候选时保留缺口，继续处理本轮其他组。
		if (!found) continue;

		// 类型零表示已到设备，只有末层才能直接写结果。
		if (curstep->arg2 == 0 /* leaf */) {
			// 一台设备只对应一个逻辑槽，叶子之后不能再有选择步骤。
			if (stride_length != 1 ||
			    (current_stepno + 1 != end_stepno)) {
				/* Either condition above implies that there's
				 * another step after a choosemsr step for the
				 * leaf type, rule is malformed, bail */
				continue;
			}
			// 设备被外部权重排除时留待下一轮从根重选，不再消耗局部碰撞次数。
			if (is_out(input->map, input->weights,
				   input->weight_len,
				   child_bucket_candidate, input->map_input)) {
				dprintk(" crush_msr_choose: item %d out\n",
					child_bucket_candidate);
				/* crush_msr_do_rule will try again,
				 * msr_descents permitting */
				continue;
			}
			// 把设备登记到末层逻辑位置，后续轮次据此跳过已填槽。
			// for collision detection
		        __attribute__((__unused__))
			int pushed = crush_msr_push_used(
				workspace, current_stepno, stride_start, stride_end,
				child_bucket_candidate);
			/* stride_length == 1, can't already be there */
			// 满槽此前已跳过，此处必须是一次新增。
			BUG_ON(!pushed);
			// final output, ordering depending on input->rule->type
			// 将逻辑位置交给输出函数，由规则类型决定是否压紧。
			crush_msr_emit_result(
				output, input->rule->type,
				stride_start, child_bucket_candidate);
			// 只有已发射的设备才计入本次新增数。
			mapped++;
		} else /* not leaf */ {
			// 非叶层后面仍需一步选择，否则该路径无法产生设备。
			if (current_stepno + 1 >= end_stepno) {
				/* Type isn't leaf, rule is malformed since there
				 * isn't another step */
				continue;
			}
			// 规则要求中间层时，候选应为拓扑中有效的负桶号。
			struct crush_bucket *child_bucket = input->map->buckets[
				-1 - child_bucket_candidate];
			// 子层继承本轮序号，以理论组宽展开，只填当前组的实际区间。
			unsigned child_mapped = crush_msr_choose(
				input, workspace, output,
				child_bucket,
				// total_descendants for recursive call
				stride_length,
				// recursive call populates
				// [stride_start, stride_end)
				stride_start, stride_end,
				// next step
				current_stepno + 1, end_stepno,
				tryno);
			// 子层返回后登记候选，即使没有新叶子也先阻止兄弟组复用。
			int pushed = crush_msr_push_used(
				workspace,
				current_stepno,
				stride_start,
				stride_end,
				child_bucket_candidate);
			/* pushed may be false if we already chose this bucket
			 * for this stride.  If so, child_mapped must have been
			 * != 0 at the time, so we still retain it */
			// 仅新占用且没有贡献叶子的桶需要撤销，旧占用可能支撑先前的成功位置。
			if (pushed && (child_mapped == 0)) {
				// no child mapped, and we didn't choose it
				// before
				undo[stride_index] = child_bucket_candidate;
			} else {
				// 复用旧桶也可能补出新设备，按子层实际新增数累计。
				mapped += child_mapped;
			}
		}
	}

	// pop unused buckets
	stride_index = 0;
	// 等同层所有组都完成判重后，再按原分组边界清理临时占用。
	for (unsigned stride_start = start_index;
	     stride_start < end_index;
	     stride_start += stride_length, ++stride_index) {
		// 未登记撤销项的组保留全部历史选择。
		if (undo[stride_index] != CRUSH_ITEM_UNDEF) {
			unsigned stride_end =
			  MIN(stride_start + stride_length, end_index);
			// 弹出该组最后追加的桶，下一轮可把它分给其他组。
			crush_msr_pop_used(
				workspace,
				current_stepno,
				stride_start,
				stride_end,
				undo[stride_index]);
		}
	}

	// 父层据新增数判断本轮选到的桶是否值得保留。
	return mapped;
}

/**
 * crush_msr_do_rule - calculate a mapping with the given input and msr rule
 *
 * msr_firstn and msr_indep rules are intended to address a limitation of
 * conventional crush rules in that they do not retry steps outside of
 * a CHOOSELEAF step.  In the case of a crush rule like
 *
 * rule replicated_rule_1 {
 *   ...
 *   step take default class hdd
 *   step chooseleaf firstn 3 type host
 *   step emit
 * }
 *
 * the chooseleaf step will ensure that if all of the osds on a
 * particular host are marked out, mappings including those OSDs would
 * end up on another host (provided that there are enough hosts).
 *
 * However, if the rule used two choose steps instead
 *
 * rule replicated_rule_1 {
 *   ...
 *   step take default class hdd
 *   step choose firstn 3 type host
 *   step choose firstn 1 type osd
 *   step emit
 * }
 *
 * marking an OSD down could cause it to be remapped to another on the same
 * host, but not to another host.  If all of the OSDs on a host are marked
 * down, the PGs will simply be degraded and unable to remap until the host
 * is removed from the CRUSH heirarchy or reweighted to 0.
 *
 * Normally, we can comfortably work around this by using a chooseleaf
 * step as in the first example, but there are cases where we want to map
 * multiple OSDs to each host (wide EC codes on small clusters, for
 * example) which can't be handled with chooseleaf as it currently
 * exists.
 *
 * rule ecpool-86 {
 *   type msr_indep
 *   ...
 *   step choosemsr 4 type host
 *   step choosemsr 4 type osd
 *   step emit
 * }
 *
 * With an 8+6 code, this rule can tolerate a host and a single OSD down without
 * becoming unavailable on 4 hosts.  It relies on ensuring that no more than 4
 * OSDs are mapped to any single host, however, which can't be done with a
 * conventional CRUSH rule without the drawback described above.  By using
 * msr_indep, this rule can deal with an OSD failure by remapping to another
 * host.
 *
 * MSR rules have some structural differences from conventional rules:
 * - The rule type determines whether the mapping is FIRSTN or INDEP.  Because
 *   the descent can retry steps, it doesn't really make sense for steps to
 *   individually specify output order and I'm not really aware of any use cases
 *   that would benefit from it.
 * - MSR rules *must* be structured as a (possibly empty) prefix of config
 *   steps (CRUSH_RULE_SET_MSR*) followed by a sequence of EMIT blocks
 *   each comprised of a TAKE step, a sequence of CHOOSE_MSR steps, and
 *   ended by an EMIT step.
 * - MSR choose steps must be choosemsr.  choose and chooseleaf are not permitted.
 *
 * MSR rules also have different requirements for working space.  Conventional
 * CRUSH requires 3 vectors of size result_max to use for working space -- two
 * to alternate as it processes each rule and one, additionally, for chooseleaf.
 * MSR rules need N vectors where N is the number of choosemsr in the longest
 * EMIT block since it needs to retain all of the choices made as part of each
 * descent.
 *
 * See crush_msr_choose for details.
 *
 * doc/dev/crush-msr.rst has an overview of the motivation behind CRUSH MSR
 * rules and should be kept up to date with any changes to implementation or
 * documentation in this file.
 *
 * @map: the crush_map
 * @ruleno: the rule id
 * @x: hash input
 * @result: pointer to result vector
 * @result_max: maximum result size
 * @weight: weight vector (for map leaves)
 * @weight_max: size of weight vector
 * @cwin: Pointer to at least map->working_size bytes of memory or NULL.
 */
// 按块执行 MSR 规则，遇到未填位置时可从该块根桶重新选择路径。
static int crush_msr_do_rule(
	const struct crush_map *map,
	int ruleno, int map_input, int *result, int result_max,
	const __u32 *weight, int weight_max,
	void *cwin, const struct crush_choose_arg *choose_args)
{
	// 先取图中两级尝试上限，再让规则前缀覆盖。
	unsigned msr_descents = map->msr_descents;
	unsigned msr_collision_tries = map->msr_collision_tries;
	struct crush_rule *rule = map->rules[ruleno];
	// 返回的步号是首个非配置步骤，执行从此处开始。
	unsigned start_stepno = crush_msr_scan_config_steps(
		rule->steps, rule->len,
		&msr_descents, &msr_collision_tries);

	// 递归共享同一份拓扑、放置种子、权重表和已解析的预算。
	struct crush_msr_input input = {
		.map = map,
		.rule = map->rules[ruleno],
		.result_max = result_max,
		.weight_len = weight_max,
		.weights = weight,
		.map_input = map_input,
		.choose_args = choose_args,
		.msr_descents = msr_descents,
		.msr_collision_tries = msr_collision_tries
	};

	// 成功数跨块累计，输出直接写入调用者提供的数组。
	struct crush_msr_output output = {
		.result_len = result_max,
		.returned_so_far = 0,
		.out = result
	};
	// 全部槽先标为缺失，INDEP 耗尽尝试后仍会返回未填位置。
	for (unsigned i = 0; i < output.result_len; ++i) {
		output.out[i] = CRUSH_ITEM_NONE;
	}

	// 逻辑起点按块宽推进，与紧凑输出累计成功数分开维护。
	unsigned start_index = 0;
	// 每次从当前 TAKE 开始定位 EMIT，桶分支结束后推进到下一块。
	while (start_stepno < input.rule->len) {
		unsigned emit_stepno, total_children;
		// 同时计算本块的理论展开宽度，供下层分组和输出截断使用。
		if (crush_msr_scan_next(
			    input.rule, input.result_max,
			    start_stepno, &total_children,
			    &emit_stepno) != 0) {
			// invalid rule, return whatever we have
			dprintk("crush_msr_scan_returned -1\n");
			// 扫描失败直接返回零，即使前面的块已经写过数组也不报告有效长度。
			return 0;
		}

		const struct crush_rule_step *take_step =
			&(input.rule->steps[start_stepno]);
		// 扫描成功后块首应当是指定起点的指令。
		BUG_ON(take_step->op != CRUSH_RULE_TAKE);

		// 非负起点已经是设备，只允许紧跟 EMIT。
		if (take_step->arg1 >= 0) {
			// 设备下无法继续选子项，遇到这种规则就返回零。
			if (start_stepno + 1 != emit_stepno) {
				// invalid rule
				dprintk("take step specifies osd, but "
					"there are subsequent choose steps\n");
				return 0;
			} else {
				// 直接发射设备时未推进步号和位置，下一轮仍会进入同一块。
				crush_msr_emit_result(
					&output, input.rule->type,
					start_index, take_step->arg1);
			}
		} else {
			dprintk("start_stepno %d\n", start_stepno);
			dprintk("root bucket: %d\n",
				input.rule->steps[start_stepno].arg1);
			// 负起点按拓扑编号定位本块每轮下降共用的根桶。
			struct crush_bucket *root_bucket = input.map->buckets[
				-1 - input.rule->steps[start_stepno].arg1];
			dprintk(
				"root bucket: %d %p\n",
				input.rule->steps[start_stepno].arg1,
				root_bucket);

			// 跳过 TAKE 后，选择步骤的区间以 EMIT 为右开边界。
			++start_stepno;
			BUG_ON(emit_stepno >= input.rule->len);
			BUG_ON(emit_stepno < start_stepno);
			BUG_ON(start_stepno >= input.rule->len);

			// 复用调用方初始化的桶工作区，选择记录从其固定部分之后开始。
			struct crush_work *cw = cwin;
			int *out_vecs[input.rule->len];
			// 按每行 result_max 个整数计算行首，实际读写按块内相对步号索引。
			for (unsigned stepno = 0;
			     stepno < input.rule->len; ++stepno) {
				out_vecs[stepno] =
					(int*)((char*)cw + map->working_size) +
					(stepno * result_max);
			}
			// 本块的选择记录覆盖全部逻辑位置，供各层递归共享。
			struct crush_msr_workspace workspace = {
				.start_stepno = start_stepno,
				.end_stepno = emit_stepno,
				.result_len = result_max,
				.crush_work = cw,
				.step_vecs = out_vecs
			};
			// 只在进入新块时清空记录，同一块重试须记住已成功的位置。
			crush_msr_clear_workspace(&workspace);


			// 各块独立计算下降轮数，不沿用前一块消耗的预算。
			unsigned tries_so_far = 0;
			// 将理论末尾截到输出容量，限制最后一组的实际写入范围。
			unsigned end_index = MIN(start_index + total_children,
						 input.result_max);
			// 用进入本块时的成功数加本块宽度，避免把前一块缺位算入本块任务。
			unsigned return_limit_for_block =
				output.returned_so_far + (end_index - start_index);
			// 轮数用尽或本块填满后即停止，不要求所有块都成功。
			while (tries_so_far < input.msr_descents &&
			       output.returned_so_far < return_limit_for_block) {
				// 从根开始新一轮，仍按完整理论宽度分组，只补实际区间的空位。
				crush_msr_choose(
					&input, &workspace, &output,
					root_bucket,
					total_children,
					start_index,
					end_index,
					start_stepno, emit_stepno,
					tries_so_far);
				dprintk("returned_so_far: %d\n",
					output.returned_so_far);
				// 即使本轮没有新增设备，也要推进轮次以改变下次散列输入。
				++tries_so_far;
			}
			// 按预定区间推进，下一个块不会接管本块未填的逻辑位置。
			start_index = end_index;
			// 越过 EMIT，把下一次扫描对准下一块的 TAKE。
			start_stepno = emit_stepno + 1;
		}
	}

	// 紧凑模式只向调用方报告实际写入的前缀长度。
	if (rule->type == CRUSH_RULE_TYPE_MSR_FIRSTN) {
		return output.returned_so_far;
	} else {
		// 固定位置模式报告全部槽位，缺失设备仍由 NONE 表示。
		return input.result_max;
	}
}

/// Return 1 if msr, 0 otherwise
// 估算工作区和执行规则使用同一个 MSR 类型判断。
static int rule_type_is_msr(int type)
{
	return type == CRUSH_RULE_TYPE_MSR_FIRSTN ||
		type == CRUSH_RULE_TYPE_MSR_INDEP;
}

// 计算指定输出容量下可供图中任一规则使用的工作区字节数。
size_t crush_work_size(const struct crush_map *map,
		       int result_max)
{
	unsigned ruleno;
	// 常规规则至少需要两行轮换工作集和一行叶子暂存。
	unsigned out_vecs = 3; /* normal do_rule needs 3 outvecs */
	// 工作区可能跨规则复用，因此按整张规则表的最大需求分配。
	for (ruleno = 0; ruleno < map->max_rules; ++ruleno) {
		const struct crush_rule *rule = map->rules[ruleno];
		// 规则编号可以稀疏，空槽没有额外开销。
		if (!rule) continue;
		// 常规规则已由三行基数覆盖，只有 MSR 需要扫描层数。
		if (!rule_type_is_msr(rule->type))
			continue;
		unsigned rule_max_msr_steps;
		// we ignore the return value because rule_max_msr_steps will be
		// populated with the longest step sequence before hitting
		// the error
		// 扫描失败时仍使用此前完整块的最大层数，执行时再检查块结构。
		(void)crush_msr_scan_rule(rule, result_max, &rule_max_msr_steps);
		// 各块和各规则复用同一片空间，行数取最大值即可。
		out_vecs = MAX(rule_max_msr_steps, out_vecs);
	}
	// 在固定桶工作区之外追加各行所需字节，result_max 的单位是槽。
	return map->working_size + result_max * out_vecs * sizeof(__u32);
}

/* This takes a chunk of memory and sets it up to be a shiny new
   working area for a CRUSH placement computation. It must be called
   on any newly allocated memory before passing it in to
   crush_do_rule. It may be used repeatedly after that, so long as the
   map has not changed. If the map /has/ changed, you must make sure
   the working size is no smaller than what was allocated and re-run
   crush_init_workspace.

   If you do retain the working space between calls to crush, make it
   thread-local. If you reinstitute the locking I've spent so much
   time getting rid of, I will be very unhappy with you. */

// 在调用者的连续内存中布置桶缓存，布局须与 crush_finalize 的计数一致。
void crush_init_workspace(const struct crush_map *m, void *v) {
	/* We work by moving through the available space and setting
	   values and pointers as we go.

	   It's a bit like Forth's use of the 'allot' word since we
	   set the pointer first and then reserve the space for it to
	   point to by incrementing the point. */
	// 工作区头放在起始地址，后续用字节指针推进。
	struct crush_work *w = (struct crush_work *)v;
	char *point = (char *)v;
	__s32 b;
	point += sizeof(struct crush_work);
	// 指针表按所有可能的桶下标分配，负桶号可直接换算定位。
	w->work = (struct crush_work_bucket **)point;
	point += m->max_buckets * sizeof(struct crush_work_bucket *);
	// 依次为实际存在的桶布置状态和排列数组。
	for (b = 0; b < m->max_buckets; ++b) {
		// 未使用的桶下标只占指针表位置，不为它分配排列。
		if (m->buckets[b] == 0)
			continue;

		// 记录当前桶状态起点，所有算法都预留排列回退所需的结构。
		w->work[b] = (struct crush_work_bucket *) point;
		switch (m->buckets[b]->alg) {
		default:
			point += sizeof(struct crush_work_bucket);
			break;
		}
		// 有效前缀长度清零，首次选择不会误用未初始化的排列内容。
		w->work[b]->perm_x = 0;
		w->work[b]->perm_n = 0;
		// 每个成员预留一个三十二位下标，下一桶紧随该数组。
		w->work[b]->perm = (__u32 *)point;
		point += m->buckets[b]->size * sizeof(__u32);
	}
	// 校验固定区恰好用完，避免桶缓存与后面的规则向量重叠。
	BUG_ON((char *)point - (char *)w != m->working_size);
}

/**
 * crush_do_rule - calculate a mapping with the given input and rule
 * @map: the crush_map
 * @ruleno: the rule id
 * @x: hash input
 * @result: pointer to result vector
 * @result_max: maximum result size
 * @weight: weight vector (for map leaves)
 * @weight_max: size of weight vector
 * @cwin: Pointer to at least map->working_size bytes of memory or NULL.
 */
// 同步计算原始放置结果，OSDMap 在求 up 时再应用 upmap 并筛除离线设备。
int crush_do_rule(const struct crush_map *map,
		  int ruleno, int x, int *result, int result_max,
		  const __u32 *weight, int weight_max,
		  void *cwin, const struct crush_choose_arg *choose_args)
{
	const struct crush_rule *rule;

	// 规则号转为无符号后统一检查负值和上界，越界时报告零项。
	if ((__u32)ruleno >= map->max_rules) {
		dprintk(" bad ruleno %d\n", ruleno);
		return 0;
	}

	// 范围内的规则槽仍须由调用方保证非空，此处直接读取类型。
	rule = map->rules[ruleno];
	// 两种 MSR 规则都保留各层选择记录，允许从块起点重新下降。
	if (rule_type_is_msr(rule->type)) {
		// 传入调用者独占的已初始化工作区，选择过程中会改写桶缓存。
		return crush_msr_do_rule(
			map,
			ruleno,
			x,
			result,
			result_max,
			weight,
			weight_max,
			cwin,
			choose_args);
	} else {
		// 常规规则只在当前选择步骤内部重试，返回各次 EMIT 累积的长度。
		return crush_do_rule_no_retry(
			map,
			ruleno,
			x,
			result,
			result_max,
			weight,
			weight_max,
			cwin,
			choose_args);
	}
}
