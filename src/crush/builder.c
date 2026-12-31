#include <string.h>
#include <math.h>
#include <stdlib.h>
#include <stdio.h>
#include <assert.h>
#include <errno.h>

#include "crush/crush.h"
#include "builder.h"

#define dprintk(args...) /* printf(args) */

#define BUG_ON(x) assert(!(x))

// 为构建或解码分配空图，拓扑和规则由调用方随后填入。
struct crush_map *crush_create()
{
	struct crush_map *m;
	m = malloc(sizeof(*m));
        // 分配失败时还没有需要逐项释放的成员。
        if (!m)
                return NULL;
	// 清空槽表指针和容量，使首次扩容能从空表开始。
	memset(m, 0, sizeof(*m));

	// 先装入 C 层默认参数，CrushWrapper 创建后还会设置自己的默认值。
	set_optimal_crush_map(m);
	return m;
}

/*
 * finalize should be called _after_ all buckets are added to the map.
 */
// 拓扑变更完成后重算设备上界和映射器所需的固定工作区字节数。
void crush_finalize(struct crush_map *map)
{
	int b;
	__u32 i;

	/* Calculate the needed working space while we do other
	   finalization tasks. */
	// 从工作区头重新计数，重复调用不会累加上次结果。
	map->working_size = sizeof(struct crush_work);
	/* Space for the array of pointers to per-bucket workspace */
	// 指针表直接按桶槽寻址，删除留下的空槽也要占一个指针。
	map->working_size += map->max_buckets *
		sizeof(struct crush_work_bucket *);

	/* calc max_devices */
	// 从零开始才能在最大编号设备被移除后缩小上界。
	map->max_devices = 0;
	for (b=0; b<map->max_buckets; b++) {
		// 跳过空槽，只有实际存在的桶才需要排列状态。
		if (map->buckets[b] == 0)
			continue;
		// 扫描所有直接子项，负桶号不会抬高非负的设备上界。
		for (i=0; i<map->buckets[b]->size; i++)
			if (map->buckets[b]->items[i] >= map->max_devices)
				// 编号允许稀疏，例如只有设备 7 时上界仍为 8。
				map->max_devices = map->buckets[b]->items[i] + 1;

		switch (map->buckets[b]->alg) {
		default:
			/* The base case, permutation variables and
			   the pointer to the permutation array. */
			// 各算法都要为按需生成的排列保留状态头。
			map->working_size += sizeof(struct crush_work_bucket);
			break;
		}
		/* Every bucket has a permutation array. */
		// 每个子项占一个排列下标，结果向量另由 crush_work_size 按输出上限计入。
		map->working_size += map->buckets[b]->size * sizeof(__u32);
	}
}



/** rules **/

// 将规则指针放入按规则号索引的表，成功后随图释放。
int crush_add_rule(struct crush_map *map, struct crush_rule *rule, int ruleno)
{
	__u32 r;

	// 负数请求自动编号，显式编号由调用方保证合法且可用。
	if (ruleno < 0) {
		// 优先复用第一个空槽，遍历到表尾才需扩容。
		for (r=0; r < map->max_rules; r++)
			if (map->rules[r] == 0)
				break;
		// 自动编号达到规则数上限会触发断言。
		assert(r < CRUSH_MAX_RULES);
	}
	else
		r = ruleno;

	// 指定的槽已在表内时直接写入，不检查旧规则是否存在。
	if (r >= map->max_rules) {
		/* expand array */
		int oldsize;
		void *_realloc = NULL;
		// 此处检查旧容量再加一，不能替调用者校验跳号指定的规则号。
		if (map->max_rules +1 > CRUSH_MAX_RULES)
			return -ENOSPC;
		oldsize = map->max_rules;
		// 新容量包含目标槽和此前跳过的所有槽。
		map->max_rules = r+1;
		if ((_realloc = realloc(map->rules, map->max_rules * sizeof(map->rules[0]))) == NULL) {
			// 原表指针仍在，但已写入的容量没有回退，规则仍归调用方。
			return -ENOMEM; 
		} else {
			map->rules = _realloc;
		} 
		// 将扩出的间隔标为空槽，供后续自动编号和销毁使用。
		memset(map->rules + oldsize, 0, (map->max_rules-oldsize) * sizeof(map->rules[0]));
	}

	/* add it */
	// 此处只保存指针，覆盖已有槽不会代为释放旧规则。
	map->rules[r] = rule;
	// 返回的是规则号，零也是成功。
	return r;
}

// 一次分配规则头及其尾随步骤，留给调用方按序填写。
struct crush_rule *crush_make_rule(int len, int type)
{
	struct crush_rule *rule;
	// 按步骤数计算字节数，调用方须提供可容纳的非负长度。
	rule = malloc(crush_rule_size(len));
        // 分配失败时没有可供填充的步骤区。
        if (!rule)
                return NULL;
	// 步骤数同时限定写入下标和映射器的解释范围。
	rule->len = len;
	// 类型决定映射器走普通规则还是多步重试路径。
	rule->type = type;
	// 保留旧格式的大小字段，实际输出上限由执行时传入。
	rule->deprecated_min_size = 1;
	rule->deprecated_max_size = 100;
	return rule;
}

/*
 * be careful; this doesn't verify that the buffer you allocated is big enough!
 */
// 在指定位置写入一条规则指令，不追加或扩容。
void crush_rule_set_step(struct crush_rule *rule, int n, int op, int arg1, int arg2)
{
	// 转成无符号后，负下标也会被正常长度的边界断言拦住。
	assert((__u32)n < rule->len);
	// 操作码决定参数含义，例如 TAKE 读取起点，CHOOSE 读取数量和类型。
	rule->steps[n].op = op;
	rule->steps[n].arg1 = arg1;
	rule->steps[n].arg2 = arg2;
}


/** buckets **/
// 查找首个可复用的桶号，此时尚未占用槽位。
int crush_get_next_bucket_id(struct crush_map *map)
{
	int pos;
	// 扫描到表尾时返回的编号会让后续插入扩容。
	for (pos=0; pos < map->max_buckets; pos++)
		if (map->buckets[pos] == 0)
			break;
	// 槽零对应桶号负一，非负编号留给设备。
	return -1 - pos;
}


// 把桶挂进拓扑表，返回状态和实际桶号分别传递。
int crush_add_bucket(struct crush_map *map,
		     int id,
		     struct crush_bucket *bucket,
		     int *idout)
{
	int pos;

	/* find a bucket id */
	// 零表示自动选号，显式桶号应当为负数。
	if (id == 0)
		id = crush_get_next_bucket_id(map);
	// 与映射器使用相同的负编号到数组下标的换算。
	pos = -1 - id;

	// 指定的桶号可能跨过多轮扩容，直到目标槽落入表内。
	while (pos >= map->max_buckets) {
		/* expand array */
		int oldsize = map->max_buckets;
		// 已有表按倍数增长，空图首次预留八个槽。
		if (map->max_buckets)
			map->max_buckets *= 2;
		else
			map->max_buckets = 8;
		void *_realloc = NULL;
		if ((_realloc = realloc(map->buckets, map->max_buckets * sizeof(map->buckets[0]))) == NULL) {
			// 扩容失败时尚未接管桶，已增大的容量也没有恢复。
			return -ENOMEM; 
		} else {
			map->buckets = _realloc;
		}
		// 只清空新槽，保留原来各桶的下标。
		memset(map->buckets + oldsize, 0, (map->max_buckets-oldsize) * sizeof(map->buckets[0]));
	}

	// 已占用的桶号拒绝覆盖，原桶仍由图持有。
	if (map->buckets[pos] != 0) {
		return -EEXIST;
	}

        /* add it */
	// 将最终编号同时反映到桶头和槽表，供正反向查找。
	bucket->id = id;
	map->buckets[pos] = bucket;

	// 只在挂接成功且调用方需要时回填编号。
	if (idout) *idout = id;
	return 0;
}

// 释放已解除父级引用的桶，调用者须先清理引用它的子项编号。
int crush_remove_bucket(struct crush_map *map, struct crush_bucket *bucket)
{
	int pos = -1 - bucket->id;
       assert(pos < map->max_buckets);
	// 先腾出槽位，后续整图销毁就会跳过该桶。
	map->buckets[pos] = NULL;
	// 按算法释放附属数组，调用方不能再使用原指针。
	crush_destroy_bucket(bucket);
	return 0;
}


/* uniform bucket */

// 等权桶只保存一份单项权重和按位置排列的子项编号。
struct crush_bucket_uniform *
crush_make_uniform_bucket(int hash, int type, int size,
			  int *items,
			  int item_weight)
{
	int i;
	struct crush_bucket_uniform *bucket;

	// 桶头独立分配，失败时没有附属数组。
	bucket = malloc(sizeof(*bucket));
        if (!bucket)
                return NULL;
	// 清零后即使在分配编号数组前失败也能走统一释放路径。
	memset(bucket, 0, sizeof(*bucket));
	// 算法标记决定后续如何解释公共头之后的字段。
	bucket->h.alg = CRUSH_BUCKET_UNIFORM;
	bucket->h.hash = hash;
	bucket->h.type = type;
	bucket->h.size = size;

	// 乘法检查还会拒绝非空桶的零单重。
	if (crush_multiplication_is_unsafe(size, item_weight))
                goto err;

	// 总权重供父桶使用，单重供按位置查询。
	bucket->h.weight = size * item_weight;
	bucket->item_weight = item_weight;

	// 空桶无需读取输入数组，后续追加仍须匹配单重。
	if (size == 0) {
		return bucket;
	}
	// 为桶保存独立副本，调用方无需维持输入数组的寿命。
	bucket->h.items = malloc(sizeof(__s32)*size);

        if (!bucket->h.items)
                goto err;

	// 保持给定顺序，排列算法按位置取回子项。
	for (i=0; i<size; i++)
		bucket->h.items[i] = items[i];

	return bucket;
err:
        // 乘法检查或分配失败均丢弃尚未挂接的桶。
        free(bucket->h.items);
        free(bucket);
        return NULL;
}


/* list bucket */

// 列表桶同时维护每项权重和截至该项的累计权重。
struct crush_bucket_list*
crush_make_list_bucket(int hash, int type, int size,
		       int *items,
		       int *weights)
{
	int i;
	int w;
	struct crush_bucket_list *bucket;

	// 先取得公共头和两个权重数组指针的存储空间。
	bucket = malloc(sizeof(*bucket));
        if (!bucket)
                return NULL;
	// 将尚未分配的指针置空，便于中途失败时统一释放。
	memset(bucket, 0, sizeof(*bucket));
	bucket->h.alg = CRUSH_BUCKET_LIST;
	bucket->h.hash = hash;
	bucket->h.type = type;
	bucket->h.size = size;

	// 空列表的总重为零，三个数组都可留空。
	if (size == 0) {
		return bucket;
	}

	// 编号数组保存映射器最终返回的子项。
	bucket->h.items = malloc(sizeof(__s32)*size);
        if (!bucket->h.items)
                goto err;


        // 单项权重作为列表逆向选择时的比较阈值。
        bucket->item_weights = malloc(sizeof(__u32)*size);
        if (!bucket->item_weights)
                goto err;
	// 前缀和给出当前项及其之前所有项的总重。
	bucket->sum_weights = malloc(sizeof(__u32)*size);
        if (!bucket->sum_weights)
                goto err;
	w = 0;
	// 按输入顺序同步构造三个数组，不能单独重排权重。
	for (i=0; i<size; i++) {
		bucket->h.items[i] = items[i];
		bucket->item_weights[i] = weights[i];

		// 累计前按无符号三十二位上界检查，失败时放弃整个桶。
		if (crush_addition_is_unsafe(w, weights[i]))
                        goto err;

		w += weights[i];
		// 先加本项再保存，首项的前缀和就是自身权重。
		bucket->sum_weights[i] = w;
		/*dprintk("pos %d item %d weight %d sum %d\n",
		  i, items[i], weights[i], bucket->sum_weights[i]);*/
	}

	// 最后一次累计值同时作为父级可见的桶重。
	bucket->h.weight = w;

	return bucket;
err:
        // 只释放本次构造拥有的数组，输入仍归调用方。
        free(bucket->sum_weights);
        free(bucket->item_weights);
        free(bucket->h.items);
        free(bucket);
        return NULL;
}


/* tree bucket */

// 用非零节点编号末尾的连续零位数表示它距叶层的高度。
static int height(int n) {
	int h = 0;
	// 叶节点编号为奇数，遇到最低有效位为一时停止。
	while ((n & 1) == 0) {
		h++;
		n = n >> 1;
	}
	return h;
}
// 检查高度位的上一位，区分节点在父节点左侧还是右侧。
static int on_right(int n, int h) {
	return n & (1 << (h+1));
}
// 从隐式二叉树的节点编号计算父节点位置。
static int parent(int n)
{
	// 当前高度决定到父节点的偏移量。
	int h = height(n);
	// 右孩子向小编号移动，左孩子向大编号移动。
	if (on_right(n, h))
		return n - (1<<h);
	else
		return n + (1<<h);
}

// 求容纳指定叶子数所需的层数，叶层也算一层。
static int calc_depth(int size)
{
	// 空树没有根节点，单叶树则从一层起算。
	if (size == 0) {
		return 0;
	}

	int depth = 1;
	// 对数量减一再统计位数，恰好填满时无需多分一层。
	int t = size - 1;
	while (t) {
		t = t >> 1;
		depth++;
	}
	return depth;
}

// 按叶序建树并把每个叶子的权重逐层累加到根。
struct crush_bucket_tree*
crush_make_tree_bucket(int hash, int type, int size,
		       int *items,    /* in leaf order */
		       int *weights)
{
	struct crush_bucket_tree *bucket;
	int depth;
	int node;
	int i, j;

	// 节点权重另行分配，桶头分配失败直接返回空指针。
	bucket = malloc(sizeof(*bucket));
        if (!bucket)
                return NULL;
	// 初始化总重及清理路径可能访问的数组指针。
	memset(bucket, 0, sizeof(*bucket));
	bucket->h.alg = CRUSH_BUCKET_TREE;
	bucket->h.hash = hash;
	bucket->h.type = type;
	bucket->h.size = size;

	// 空树不建立节点数组，也不执行根权重校验。
	if (size == 0) {
		/* printf("size 0 depth 0 nodes 0\n"); */
		return bucket;
	}

	// 编号数组只保存叶子对应的子项，内部节点不占子项位置。
	bucket->h.items = malloc(sizeof(__s32)*size);
        if (!bucket->h.items)
                goto err;

	/* calc tree depth */
	// 按完整树预留节点槽，零号槽不参与选取。
	depth = calc_depth(size);
	bucket->num_nodes = 1 << depth;
	dprintk("size %d depth %d nodes %d\n", size, depth, bucket->num_nodes);

        // 权重表同时容纳叶权重和内部子树总重。
        bucket->node_weights = malloc(sizeof(__u32)*bucket->num_nodes);
        if (!bucket->node_weights)
                goto err;

	memset(bucket->h.items, 0, sizeof(__s32)*bucket->h.size);
	// 未使用的叶子和待累计的内部节点都从零开始。
	memset(bucket->node_weights, 0, sizeof(__u32)*bucket->num_nodes);

	// 每轮写入一个叶子，并更新它到根的唯一路径。
	for (i=0; i<size; i++) {
		bucket->h.items[i] = items[i];
		// 将从零开始的子项位置换成奇数叶节点号。
		node = crush_calc_tree_node(i);
		dprintk("item %d node %d weight %d\n", i, node, weights[i]);
		bucket->node_weights[node] = weights[i];

		// 先检查桶总重能否容纳该叶子。
		if (crush_addition_is_unsafe(bucket->h.weight, weights[i]))
                        goto err;

		bucket->h.weight += weights[i];
		// 从叶子的上一级开始，每层只更新一个祖先。
		for (j=1; j<depth; j++) {
			node = parent(node);

                        // 任一子树累计越界都不能返回这棵树。
                        if (crush_addition_is_unsafe(bucket->node_weights[node], weights[i]))
                                goto err;

			bucket->node_weights[node] += weights[i];
			dprintk(" node %d weight %d\n", node, bucket->node_weights[node]);
		}
	}
	// 根在节点数组中点，其权重应等于所有叶子的总和。
	BUG_ON(bucket->node_weights[bucket->num_nodes/2] != bucket->h.weight);

	return bucket;
err:
        // 失败时连同已部分累加的节点数组一起释放。
        free(bucket->node_weights);
        free(bucket->h.items);
        free(bucket);
        return NULL;
}



/* straw bucket */

/*
 * this code was written 8 years ago.  i have a vague recollection of
 * drawing boxes underneath bars of different lengths, where the bar
 * length represented the probability/weight, and that there was some
 * trial and error involved in arriving at this implementation.
 * however, reading the code now after all this time, the intuition
 * that motivated is lost on me.  lame.  my only excuse is that I now
 * know that the approach is fundamentally flawed and am not
 * particularly motivated to reconstruct the flawed reasoning.
 *
 * as best as i can remember, the idea is: sort the weights, and start
 * with the smallest.  arbitrarily scale it at 1.0 (16-bit fixed
 * point).  look at the next larger weight, and calculate the scaling
 * factor for that straw based on the relative difference in weight so
 * far.  what's not clear to me now is why we are looking at wnext
 * (the delta to the next bigger weight) for all remaining weights,
 * and slicing things horizontally instead of considering just the
 * next item or set of items.  or why pow() is used the way it is.
 *
 * note that the original version 1 of this function made special
 * accommodation for the case where straw lengths were identical.  this
 * is also flawed in a non-obvious way; version 2 drops the special
 * handling and appears to work just as well.
 *
 * moral of the story: if you do something clever, write down why it
 * works.
 */
// 按图中的计算版本生成旧式 straw 桶的定点签长。
int crush_calc_straw(struct crush_map *map, struct crush_bucket_straw *bucket)
{
	int *reverse;
	int i, j, k;
	double straw, wbelow, lastw, wnext, pbelow;
	int numleft;
	int size = bucket->h.size;
	__u32 *weights = bucket->item_weights;

	/* reverse sort by weight (simple insertion sort) */
	// 排序只移动下标，避免改变桶内编号与权重的对应关系。
	reverse = malloc(sizeof(int) * size);
        // 临时索引分配失败时尚未改写签长。
        if (!reverse)
                return -ENOMEM;
	// 非空时先把首项作为已排序前缀。
	if (size)
		reverse[0] = 0;
	// 将后续每项插入已排序前缀，权重从小到大排列。
	for (i=1; i<size; i++) {
		for (j=0; j<i; j++) {
			// 只在严格更大处插入，等权项保持原顺序。
			if (weights[i] < weights[reverse[j]]) {
				/* insert here */
				// 从后向前腾出位置，避免覆盖还未搬移的下标。
				for (k=i; k>j; k--)
					reverse[k] = reverse[k-1];
				reverse[j] = i;
				break;
			}
		}
		// 没有更大权重时直接接在前缀末尾。
		if (j == i)
			reverse[i] = i;
	}

	// 初始签长取一，后续按相邻权重差逐步放大。
	numleft = size;
	straw = 1.0;
	wbelow = 0;
	lastw = 0;

	i=0;
	// 沿排序下标计算，签长写回原始子项位置。
	while (i < size) {
		// 版本零保留历史上对零权重和同权组的计数方式。
		if (map->straw_calc_version == 0) {
			/* zero weight items get 0 length straws! */
			// 零权重写零签长，旧路径不扣减剩余项数。
			if (weights[reverse[i]] == 0) {
				bucket->straws[reverse[i]] = 0;
				i++;
				continue;
			}

			/* set this item's straw */
			// 将浮点签长按一等于 65536 转成定点值。
			bucket->straws[reverse[i]] = straw * 0x10000;
			dprintk("item %d at %d weight %d straw %d (%lf)\n",
				bucket->h.items[reverse[i]],
				reverse[i], weights[reverse[i]],
				bucket->straws[reverse[i]], straw);
			i++;
			// 末项已经写完，不再读取下一项。
			if (i == size)
				break;

			/* same weight as previous? */
			// 同权项沿用当前签长，直到遇到不同权重再更新。
			if (weights[reverse[i]] == weights[reverse[i-1]]) {
				dprintk("same as previous\n");
				continue;
			}

			/* adjust straw for next guy */
			// 累加从上一权重层到本层的差额。
			wbelow += ((double)weights[reverse[i-1]] - lastw) *
				numleft;
			// 旧算法按下一组等权项的数量扣减剩余计数。
			for (j=i; j<size; j++)
				if (weights[reverse[j]] == weights[reverse[i]])
					numleft--;
				else
					break;
			// 用下一层权重差和剩余计数求出新增部分。
			wnext = numleft * (weights[reverse[i]] -
					   weights[reverse[i-1]]);
			pbelow = wbelow / (wbelow + wnext);
			dprintk("wbelow %lf  wnext %lf  pbelow %lf  numleft %d\n",
				wbelow, wnext, pbelow, numleft);

			// 将累计占比换算为下一项的签长倍率。
			straw *= pow((double)1.0 / pbelow, (double)1.0 /
				     (double)numleft);

			// 记住已累计到的权重，下一轮只计新增差额。
			lastw = weights[reverse[i-1]];
		// 新路径按项递减计数，不再提前扫描整个同权组。
		} else if (map->straw_calc_version >= 1) {
			/* zero weight items get 0 length straws! */
			if (weights[reverse[i]] == 0) {
				bucket->straws[reverse[i]] = 0;
				i++;
				// 零权重虽不参与倍率计算，仍消耗一个位置。
				numleft--;
				continue;
			}

			/* set this item's straw */
			// 写回本项签长后才为下一项更新倍率。
			bucket->straws[reverse[i]] = straw * 0x10000;
			dprintk("item %d at %d weight %d straw %d (%lf)\n",
				bucket->h.items[reverse[i]],
				reverse[i], weights[reverse[i]],
				bucket->straws[reverse[i]], straw);
			i++;
			// 最后一项没有下一层权重差可算。
			if (i == size)
				break;

			/* adjust straw for next guy */
			// 先按当前计数累计，再排除已写完的这一项。
			wbelow += ((double)weights[reverse[i-1]] - lastw) *
				numleft;
			numleft--;
			// 相邻等权时差额为零，倍率自然为一。
			wnext = numleft * (weights[reverse[i]] -
					   weights[reverse[i-1]]);
			pbelow = wbelow / (wbelow + wnext);
			dprintk("wbelow %lf  wnext %lf  pbelow %lf  numleft %d\n",
				wbelow, wnext, pbelow, numleft);

			// 使用扣减后的剩余项数计算下一轮签长。
			straw *= pow((double)1.0 / pbelow, (double)1.0 /
				     (double)numleft);

			lastw = weights[reverse[i-1]];
		}
	}

	// 桶保留签长数组，排序索引到此即可释放。
	free(reverse);
	return 0;
}

// 构造旧式抽签桶，签长计算成功后才交给调用方。
struct crush_bucket_straw *
crush_make_straw_bucket(struct crush_map *map,
			int hash,
			int type,
			int size,
			int *items,
			int *weights)
{
	struct crush_bucket_straw *bucket;
	int i;

	// 先分配桶头，失败时尚无数组需要释放。
	bucket = malloc(sizeof(*bucket));
        if (!bucket)
                return NULL;
	// 清零总重和指针，允许在任意分配阶段转到同一清理出口。
	memset(bucket, 0, sizeof(*bucket));
	bucket->h.alg = CRUSH_BUCKET_STRAW;
	bucket->h.hash = hash;
	bucket->h.type = type;
	bucket->h.size = size;

        // 编号、权重和签长分开分配，三者按同一下标对应。
        bucket->h.items = malloc(sizeof(__s32)*size);
        if (!bucket->h.items)
                goto err;
	// 保存原权重，后续增删时仍需据此重算签长。
	bucket->item_weights = malloc(sizeof(__u32)*size);
        if (!bucket->item_weights)
                goto err;
        // 签长单独保存，映射时用它缩放哈希抽签值。
        bucket->straws = malloc(sizeof(__u32)*size);
        if (!bucket->straws)
                goto err;

	// 保留输入顺序并累计总重，此处未逐次检查溢出。
	for (i=0; i<size; i++) {
		bucket->h.items[i] = items[i];
		bucket->h.weight += weights[i];
		bucket->item_weights[i] = weights[i];
	}

        // 签长依赖全桶权重和图的计算版本，须等所有项就位。
        if (crush_calc_straw(map, bucket) < 0)
                goto err;

	return bucket;
err:
        // 任一步失败都丢弃未挂接的桶及已分配的数组。
        free(bucket->straws);
        free(bucket->item_weights);
        free(bucket->h.items);
        free(bucket);
        return NULL;
}

// 为 straw2 保留基础权重，实际抽取时还可按位置覆盖。
struct crush_bucket_straw2 *
crush_make_straw2_bucket(struct crush_map *map,
			 int hash,
			 int type,
			 int size,
			 int *items,
			 int *weights)
{
	struct crush_bucket_straw2 *bucket;
	int i;

	// 桶体分配失败时直接返回空指针。
	bucket = malloc(sizeof(*bucket));
        if (!bucket)
                return NULL;
	// 从零总重和空数组开始，便于构造空桶。
	memset(bucket, 0, sizeof(*bucket));
	bucket->h.alg = CRUSH_BUCKET_STRAW2;
	bucket->h.hash = hash;
	bucket->h.type = type;
	bucket->h.size = size;

	// 空桶无需分配编号和权重数组。
	if (size == 0) {
		return bucket;
	}

        // 复制编号后调用方可释放输入数组。
        bucket->h.items = malloc(sizeof(__s32)*size);
        if (!bucket->h.items)
                goto err;
	bucket->item_weights = malloc(sizeof(__u32)*size);
        // 权重表分配失败时还要回收已分配的编号表。
        if (!bucket->item_weights)
                goto err;

	// 按相同位置存放编号和基础权重，不预计算签长。
	for (i=0; i<size; i++) {
		bucket->h.items[i] = items[i];
		bucket->h.weight += weights[i];
		bucket->item_weights[i] = weights[i];
	}

	return bucket;
err:
        // 仅回收本次构造分配的内存。
        free(bucket->item_weights);
        free(bucket->h.items);
        free(bucket);
        return NULL;
}



// 根据算法构造具体桶，通过首成员返回统一桶指针。
struct crush_bucket*
crush_make_bucket(struct crush_map *map,
		  int alg, int hash, int type, int size,
		  int *items,
		  int *weights)
{
	int item_weight;

	switch (alg) {
	case CRUSH_BUCKET_UNIFORM:
		// 等权桶只读取第一个权重，不检查其余值是否相等。
		if (size && weights)
			item_weight = weights[0];
		else
			// 空桶或缺少权重数组时将共享单重设为零。
			item_weight = 0;
		// 由等权构造器检查数量与单重的乘积。
		return (struct crush_bucket *)crush_make_uniform_bucket(hash, type, size, items, item_weight);

	case CRUSH_BUCKET_LIST:
		// 列表需要同时生成前缀和。
		return (struct crush_bucket *)crush_make_list_bucket(hash, type, size, items, weights);

	case CRUSH_BUCKET_TREE:
		// 树按叶子顺序建立各级节点权重。
		return (struct crush_bucket *)crush_make_tree_bucket(hash, type, size, items, weights);

	case CRUSH_BUCKET_STRAW:
		// 旧式抽签依赖图中的签长计算版本。
		return (struct crush_bucket *)crush_make_straw_bucket(map, hash, type, size, items, weights);
	case CRUSH_BUCKET_STRAW2:
		// straw2 仅复制各项基础数据。
		return (struct crush_bucket *)crush_make_straw2_bucket(map, hash, type, size, items, weights);
	}
	// 无法识别桶布局时返回空指针。
	return 0;
}


/************************************************/

// 向等权桶追加编号，所有成员继续共用同一单重。
int crush_add_uniform_bucket_item(struct crush_bucket_uniform *bucket, int item, int weight)
{
        int newsize = bucket->h.size + 1;
	void *_realloc = NULL;

	/* In such situation 'CRUSH_BUCKET_UNIFORM', the weight
	   provided for the item should be the same as
	   bucket->item_weight defined with 'crush_make_bucket'. This
	   assumption is enforced by the return value which is always
	   0. */
	// 无法表达例外权重，单重不符时在扩容前拒绝。
	if (bucket->item_weight != weight) {
	  return -EINVAL;
	}

	// 只需扩展编号数组，失败时原数组仍在。
	if ((_realloc = realloc(bucket->h.items, sizeof(__s32)*newsize)) == NULL) {
		return -ENOMEM;
	} else {
		bucket->h.items = _realloc;
	}

	// 新编号先写在当前逻辑范围之外。
	bucket->h.items[newsize-1] = item;

        // 越界时数组已经扩容，但有效长度和总重尚未增加。
        if (crush_addition_is_unsafe(bucket->h.weight, weight))
                return -ERANGE;

        // 检查通过后才把新项计入总重和长度。
        bucket->h.weight += weight;
        bucket->h.size++;

        return 0;
}

// 在列表尾部增加编号、权重和包含新项的前缀和。
int crush_add_list_bucket_item(struct crush_bucket_list *bucket, int item, int weight)
{
        int newsize = bucket->h.size + 1;
	void *_realloc = NULL;

	// 三个数组依次扩容，后续失败不撤销之前成功的扩容。
	if ((_realloc = realloc(bucket->h.items, sizeof(__s32)*newsize)) == NULL) {
		return -ENOMEM;
	} else {
		bucket->h.items = _realloc;
	}
	// 单重数组必须容纳与编号相同的尾槽。
	if ((_realloc = realloc(bucket->item_weights, sizeof(__u32)*newsize)) == NULL) {
		return -ENOMEM;
	} else {
		bucket->item_weights = _realloc;
	}
	// 最后为新的累计权重分配位置。
	if ((_realloc = realloc(bucket->sum_weights, sizeof(__u32)*newsize)) == NULL) {
		return -ENOMEM;
	} else {
		bucket->sum_weights = _realloc;
	}
	
	// 先填入新项，不修改旧前缀。
	bucket->h.items[newsize-1] = item;
	bucket->item_weights[newsize-1] = weight;
	// 非首项从原末项的前缀和继续累计。
	if (newsize > 1) {

                // 累计越界时尾槽仍在有效长度之外。
                if (crush_addition_is_unsafe(bucket->sum_weights[newsize-2], weight))
                        return -ERANGE;

                bucket->sum_weights[newsize-1] = bucket->sum_weights[newsize-2] + weight;
	}

        else {
                // 首项没有前驱，前缀和就是自己的权重。
                bucket->sum_weights[newsize-1] = weight;
        }

	// 前缀就绪后再更新桶头。
	bucket->h.weight += weight;
	bucket->h.size++;
	return 0;
}

// 在树尾添加叶子并沿父链更新子树权重。
int crush_add_tree_bucket_item(struct crush_bucket_tree *bucket, int item, int weight)
{
	int newsize = bucket->h.size + 1;
	// 叶数越过二的幂时需要增高一层。
	int depth = calc_depth(newsize);;
	int node;
	int j;
	void *_realloc = NULL;

	// 节点容量先写入，后续分配失败不会恢复它。
	bucket->num_nodes = 1 << depth;

	// 子项数组只为新叶多留一个编号。
	if ((_realloc = realloc(bucket->h.items, sizeof(__s32)*newsize)) == NULL) {
		return -ENOMEM;
	} else {
		bucket->h.items = _realloc;
	}
	// 节点数组按树容量调整，新增区域不会由 realloc 清零。
	if ((_realloc = realloc(bucket->node_weights, sizeof(__u32)*bucket->num_nodes)) == NULL) {
		return -ENOMEM;
	} else {
		bucket->node_weights = _realloc;
	}

	// 将末项位置换算为叶节点号后写入单重。
	node = crush_calc_tree_node(newsize-1);
	bucket->node_weights[node] = weight;

	/* if the depth increase, we need to initialize the new root node's weight before add bucket item */
	int root = bucket->num_nodes/2;
	// 新叶紧邻新根右侧时，原树成为左子树。
	if (depth >= 2 && (node - 1) == root) {
		/* if the new item is the first node in right sub tree, so
		* the root node initial weight is left sub tree's weight
		*/
		// 新根先继承旧根总重，随后再累加新叶。
		bucket->node_weights[root] = bucket->node_weights[root/2];
	}

	// 每层只更新一个祖先，单叶树无需向上累计。
	for (j=1; j<depth; j++) {
		node = parent(node);

                // 中途越界时已更新的低层节点不会回滚。
                if (crush_addition_is_unsafe(bucket->node_weights[node], weight))
                        return -ERANGE;

		bucket->node_weights[node] += weight;
                dprintk(" node %d weight %d\n", node, bucket->node_weights[node]);
	}


	// 桶头检查晚于祖先更新，失败不表示树未改变。
	if (crush_addition_is_unsafe(bucket->h.weight, weight))
                return -ERANGE;
	
	// 最后才写入编号并增加桶头总重和长度。
	bucket->h.items[newsize-1] = item;
        bucket->h.weight += weight;
        bucket->h.size++;

	return 0;
}

// 旧式抽签桶追加后要按整桶权重重算签长。
int crush_add_straw_bucket_item(struct crush_map *map,
				struct crush_bucket_straw *bucket,
				int item, int weight)
{
	int newsize = bucket->h.size + 1;

	void *_realloc = NULL;

	// 扩展编号数组并保留原顺序。
	if ((_realloc = realloc(bucket->h.items, sizeof(__s32)*newsize)) == NULL) {
		return -ENOMEM;
	} else {
		bucket->h.items = _realloc;
	}
	// 为原始权重预留同一下标，失败时编号数组已扩容。
	if ((_realloc = realloc(bucket->item_weights, sizeof(__u32)*newsize)) == NULL) {
		return -ENOMEM;
	} else {
		bucket->item_weights = _realloc;
	}
	// 签长数组也必须能容纳新成员。
	if ((_realloc = realloc(bucket->straws, sizeof(__u32)*newsize)) == NULL) {
		return -ENOMEM;
	} else {
		bucket->straws = _realloc;
	}

	// 在未计数的尾槽写入编号与单重。
	bucket->h.items[newsize-1] = item;
	bucket->item_weights[newsize-1] = weight;

	// 总重无法表示时不增加有效项数。
	if (crush_addition_is_unsafe(bucket->h.weight, weight))
                return -ERANGE;

	// 先计入新项，签长计算才能遍历到它。
	bucket->h.weight += weight;
	bucket->h.size++;
	
	// 重算失败直接上报，此时长度与总重已经改变。
	return crush_calc_straw(map, bucket);
}

// 追加 straw2 基础数据，位置覆盖参数由外层封装另行扩充。
int crush_add_straw2_bucket_item(struct crush_map *map,
				 struct crush_bucket_straw2 *bucket,
				 int item, int weight)
{
	int newsize = bucket->h.size + 1;

	void *_realloc = NULL;

	// 编号扩容失败时不触碰权重表。
	if ((_realloc = realloc(bucket->h.items, sizeof(__s32)*newsize)) == NULL) {
		return -ENOMEM;
	} else {
		bucket->h.items = _realloc;
	}
	// 权重扩容失败时有效长度仍是原值。
	if ((_realloc = realloc(bucket->item_weights, sizeof(__u32)*newsize)) == NULL) {
		return -ENOMEM;
	} else {
		bucket->item_weights = _realloc;
	}

	// 尾槽按相同下标记录子项及其基础权重。
	bucket->h.items[newsize-1] = item;
	bucket->item_weights[newsize-1] = weight;

	// 拒绝会使总重回绕的追加。
	if (crush_addition_is_unsafe(bucket->h.weight, weight))
                return -ERANGE;

	// 更新总重和长度后即可按新权重抽取。
	bucket->h.weight += weight;
	bucket->h.size++;

	return 0;
}

// 根据桶头算法分派追加，保留各算法的错误码。
int crush_bucket_add_item(struct crush_map *map,
			  struct crush_bucket *b, int item, int weight)
{
	switch (b->alg) {
	case CRUSH_BUCKET_UNIFORM:
		// 等权路径先核对共享单重。
		return crush_add_uniform_bucket_item((struct crush_bucket_uniform *)b, item, weight);
	case CRUSH_BUCKET_LIST:
		// 列表尾插只新增一个前缀值。
		return crush_add_list_bucket_item((struct crush_bucket_list *)b, item, weight);
	case CRUSH_BUCKET_TREE:
		// 树可能需要增高并初始化新根。
		return crush_add_tree_bucket_item((struct crush_bucket_tree *)b, item, weight);
	case CRUSH_BUCKET_STRAW:
		// 旧式抽签需要读取签长版本。
		return crush_add_straw_bucket_item(map, (struct crush_bucket_straw *)b, item, weight);
	case CRUSH_BUCKET_STRAW2:
		// 新式抽签无需签长缓存。
		return crush_add_straw2_bucket_item(map, (struct crush_bucket_straw2 *)b, item, weight);
	default:
		// 未知布局无法确定需要扩展的数组。
		return -1;
	}
}

/************************************************/

// 从等权桶移除首个匹配项并缩减编号数组。
int crush_remove_uniform_bucket_item(struct crush_bucket_uniform *bucket, int item)
{
	unsigned i, j;
	int newsize;
	void *_realloc = NULL;
	
	// 首个匹配位置就是后续左移的起点。
	for (i = 0; i < bucket->h.size; i++)
		if (bucket->h.items[i] == item)
			break;
	// 缺项时保留原数组和权重。
	if (i == bucket->h.size)
		return -ENOENT;

	// 左移末轮仍读取旧长度下标，该位置超出原有逻辑范围。
	for (j = i; j < bucket->h.size; j++)
		bucket->h.items[j] = bucket->h.items[j+1];
	// 缩容之前已减小有效长度。
	newsize = --bucket->h.size;
	// 总重不足一个单重时归零，避免无符号下溢。
	if (bucket->item_weight < bucket->h.weight)
		bucket->h.weight -= bucket->item_weight;
	else
		bucket->h.weight = 0;

	// 请求大小可能为零，空返回在这里也会被当作分配失败。
	if ((_realloc = realloc(bucket->h.items, sizeof(__s32)*newsize)) == NULL) {
		return -ENOMEM;
	} else {
		bucket->h.items = _realloc;
	}
	return 0;
}

// 从列表删除一项，并扣除其对后续前缀的贡献。
int crush_remove_list_bucket_item(struct crush_bucket_list *bucket, int item)
{
	unsigned i, j;
	int newsize;
	unsigned weight;

	// 命中后停止，之前的前缀无需更新。
	for (i = 0; i < bucket->h.size; i++)
		if (bucket->h.items[i] == item)
			break;
	// 缺项时直接报错，不进入缩容路径。
	if (i == bucket->h.size)
		return -ENOENT;

	// 左移会覆盖原权重，先保存待扣除的值。
	weight = bucket->item_weights[i];
	// 三个数组同步左移，末轮源下标等于旧长度。
	for (j = i; j < bucket->h.size; j++) {
		bucket->h.items[j] = bucket->h.items[j+1];
		bucket->item_weights[j] = bucket->item_weights[j+1];
		// 后继的累计值包含被删项，移入时须扣除它。
		bucket->sum_weights[j] = bucket->sum_weights[j+1] - weight;
	}
	// 桶总重最多扣到零。
	if (weight < bucket->h.weight)
		bucket->h.weight -= weight;
	else
		bucket->h.weight = 0;
	// 缩减数组前逻辑删除已经完成。
	newsize = --bucket->h.size;
	
	void *_realloc = NULL;

	// 三次缩容独立生效，任一次失败都不恢复已删除的项。
	if ((_realloc = realloc(bucket->h.items, sizeof(__s32)*newsize)) == NULL) {
		return -ENOMEM;
	} else {
		bucket->h.items = _realloc;
	}
	// 单项权重按剩余编号数缩减。
	if ((_realloc = realloc(bucket->item_weights, sizeof(__u32)*newsize)) == NULL) {
		return -ENOMEM;
	} else {
		bucket->item_weights = _realloc;
	}
	// 最后裁掉失效的末尾累计值。
	if ((_realloc = realloc(bucket->sum_weights, sizeof(__u32)*newsize)) == NULL) {
		return -ENOMEM;
	} else {
		bucket->sum_weights = _realloc;
	}
	return 0;
}

// 树删除保留中间叶子的位置，只裁掉尾部连续零权重叶。
int crush_remove_tree_bucket_item(struct crush_bucket_tree *bucket, int item)
{
	unsigned i;
	unsigned newsize;

	// 逐个检查叶序对应的编号，命中后只删除一次。
	for (i = 0; i < bucket->h.size; i++) {
		int node;
		unsigned weight;
		int j;
		// 按删除前的深度确定祖先层数。
		int depth = calc_depth(bucket->h.size);

		// 跳过其他编号，避免改动无关子树。
		if (bucket->h.items[i] != item)
			continue;

		// 清空编号并将对应叶权重置零，其他叶子无需改号。
		bucket->h.items[i] = 0;
		node = crush_calc_tree_node(i);
		weight = bucket->node_weights[node];
		bucket->node_weights[node] = 0;

		// 从父节点到根逐层扣掉原权重。
		for (j = 1; j < depth; j++) {
			node = parent(node);
			bucket->node_weights[node] -= weight;
			dprintk(" node %d weight %d\n", node, bucket->node_weights[node]);
		}
		// 桶头另行扣减，余额不足时归零。
		if (weight < bucket->h.weight)
			bucket->h.weight -= weight;
		else
			bucket->h.weight = 0;
		break;
	}
	// 未命中则不进入尾部裁剪。
	if (i == bucket->h.size)
		return -ENOENT;

	newsize = bucket->h.size;
	// 从末尾逆查，遇到第一个非零叶即停止。
	while (newsize > 0) {
		int node = crush_calc_tree_node(newsize - 1);
		// 裁剪依据是权重，原本就在尾部的零重项也会被裁掉。
		if (bucket->node_weights[node])
			break;
		--newsize;
	}

	// 只有尾部缩短时才调整数组。
	if (newsize != bucket->h.size) {
		int olddepth, newdepth;

		void *_realloc = NULL;

		// 编号缩容失败不会恢复此前清零的叶子。
		if ((_realloc = realloc(bucket->h.items, sizeof(__s32)*newsize)) == NULL) {
			return -ENOMEM;
		} else {
			bucket->h.items = _realloc;
		}

		// 比较裁剪前后的层数，判断能否收回上层节点空间。
		olddepth = calc_depth(bucket->h.size);
		newdepth = calc_depth(newsize);
		// 深度不变时可沿用原节点数组。
		if (olddepth != newdepth) {
			bucket->num_nodes = 1 << newdepth;
			// 若此处失败，编号数组已缩减且节点容量字段已改写。
			if ((_realloc = realloc(bucket->node_weights, 
						sizeof(__u32)*bucket->num_nodes)) == NULL) {
				return -ENOMEM;
			} else {
				bucket->node_weights = _realloc;
			}
		}

		// 数组调整完成后才更新子项长度。
		bucket->h.size = newsize;
	}
	return 0;
}

// 删除旧式抽签子项后按剩余权重重新标定签长。
int crush_remove_straw_bucket_item(struct crush_map *map,
				   struct crush_bucket_straw *bucket, int item)
{
	int newsize = bucket->h.size - 1;
	unsigned i, j;

	// 查找首个匹配编号，保留其余项的相对顺序。
	for (i = 0; i < bucket->h.size; i++) {
		if (bucket->h.items[i] == item) {
			// 从桶总重扣除命中项，最小保留零。
			if (bucket->item_weights[i] < bucket->h.weight)
				bucket->h.weight -= bucket->item_weights[i];
			else
				bucket->h.weight = 0;
			// 只搬移编号和权重，签长会整体重算。
			for (j = i; j < bucket->h.size - 1; j++) {
				bucket->h.items[j] = bucket->h.items[j+1];
				bucket->item_weights[j] = bucket->item_weights[j+1];
			}
			break;
		}
	}
	// 找不到目标时不改变长度。
	if (i == bucket->h.size)
		return -ENOENT;
	bucket->h.size--;
	// 删空时保留原分配，避免零长缩容和无意义的重算。
	if (bucket->h.size == 0) {
		/* don't bother reallocating */
		return 0;
	}
	void *_realloc = NULL;

	// 非空时依次缩容，返回错误也不会恢复原项数。
	if ((_realloc = realloc(bucket->h.items, sizeof(__s32)*newsize)) == NULL) {
		return -ENOMEM;
	} else {
		bucket->h.items = _realloc;
	}
	// 保证剩余权重与左移后的编号对齐。
	if ((_realloc = realloc(bucket->item_weights, sizeof(__u32)*newsize)) == NULL) {
		return -ENOMEM;
	} else {
		bucket->item_weights = _realloc;
	}
	// 为接下来写入的新签长保留足够的槽位。
	if ((_realloc = realloc(bucket->straws, sizeof(__u32)*newsize)) == NULL) {
		return -ENOMEM;
	} else {
		bucket->straws = _realloc;
	}

	// 旧签长依赖已删除项，不能仅靠左移复用。
	return crush_calc_straw(map, bucket);
}

// 删除 straw2 的首个匹配项，维持基础编号和权重的配对。
int crush_remove_straw2_bucket_item(struct crush_map *map,
				    struct crush_bucket_straw2 *bucket, int item)
{
	int newsize = bucket->h.size - 1;
	unsigned i, j;

	// 逐项比对编号，找到后结束搜索。
	for (i = 0; i < bucket->h.size; i++) {
		if (bucket->h.items[i] == item) {
			// 扣除本项贡献时防止总重下溢。
			if (bucket->item_weights[i] < bucket->h.weight)
				bucket->h.weight -= bucket->item_weights[i];
			else
				bucket->h.weight = 0;
			// 从后继填补空缺，最后一次只读原末项。
			for (j = i; j < bucket->h.size - 1; j++) {
				bucket->h.items[j] = bucket->h.items[j+1];
				bucket->item_weights[j] = bucket->item_weights[j+1];
			}
			break;
		}
	}
	// 未命中时不使用预先计算的缩减长度。
	if (i == bucket->h.size)
		return -ENOENT;

	bucket->h.size--;
	// 删空后数组随桶保留，可供再次追加或统一释放。
	if (!newsize) {
		/* don't bother reallocating a 0-length array. */
		return 0;
	}

	void *_realloc = NULL;

	// 删除已经生效，缩容错误不会自动补回该项。
	if ((_realloc = realloc(bucket->h.items, sizeof(__s32)*newsize)) == NULL) {
		return -ENOMEM;
	} else {
		bucket->h.items = _realloc;
	}
	// 收缩基础权重数组，无需更新签长。
	if ((_realloc = realloc(bucket->item_weights, sizeof(__u32)*newsize)) == NULL) {
		return -ENOMEM;
	} else {
		bucket->item_weights = _realloc;
	}

	return 0;
}

// 删除当前桶中的一条引用，被引用的子桶仍由图持有。
int crush_bucket_remove_item(struct crush_map *map, struct crush_bucket *b, int item)
{
	switch (b->alg) {
	case CRUSH_BUCKET_UNIFORM:
		// 等权桶只需移动编号并扣除共享单重。
		return crush_remove_uniform_bucket_item((struct crush_bucket_uniform *)b, item);
	case CRUSH_BUCKET_LIST:
		// 列表还要修正后缀的累计权重。
		return crush_remove_list_bucket_item((struct crush_bucket_list *)b, item);
	case CRUSH_BUCKET_TREE:
		// 树中间的空位会保留下来。
		return crush_remove_tree_bucket_item((struct crush_bucket_tree *)b, item);
	case CRUSH_BUCKET_STRAW:
		// 签长按图的版本重新计算。
		return crush_remove_straw_bucket_item(map, (struct crush_bucket_straw *)b, item);
	case CRUSH_BUCKET_STRAW2:
		// straw2 直接压紧两张基础数组。
		return crush_remove_straw2_bucket_item(map, (struct crush_bucket_straw2 *)b, item);
	default:
		// 未知布局无法确定应移动哪些数组。
		return -1;
	}
}


/************************************************/

// 等权桶忽略指定编号，一次调整全部成员的单重。
int crush_adjust_uniform_bucket_item_weight(struct crush_bucket_uniform *bucket, int item, int weight)
{
	// 返回整桶变化量，单重差要乘以成员数。
	int diff = (weight - bucket->item_weight) * bucket->h.size;

	// 更新共享单重，再据当前项数重建总重。
	bucket->item_weight = weight;
	bucket->h.weight = bucket->item_weight * bucket->h.size;

	return diff;
}

// 修改列表中首个匹配项，并将差额传播给受影响的前缀。
int crush_adjust_list_bucket_item_weight(struct crush_bucket_list *bucket, int item, int weight)
{
	int diff;
	unsigned i, j;

	// 查找编号对应的位置，之前的前缀不含该项。
	for (i = 0; i < bucket->h.size; i++) {
		if (bucket->h.items[i] == item)
			break;
	}
	// 未找到与权重未变都返回零。
	if (i == bucket->h.size)
		return 0;

	// 覆盖旧值前计算差额，降权时差额可以为负。
	diff = weight - bucket->item_weights[i];
	bucket->item_weights[i] = weight;
	bucket->h.weight += diff;

	// 从本项到末项的每个累计值都包含该差额。
	for (j = i; j < bucket->h.size; j++)
		bucket->sum_weights[j] += diff;

	return diff;
}

// 改写叶权重并同步到根路径上的子树总重。
int crush_adjust_tree_bucket_item_weight(struct crush_bucket_tree *bucket, int item, int weight)
{
	int diff;
	int node;
	unsigned i, j;
	// 当前深度限定向上传播的层数。
	unsigned depth = calc_depth(bucket->h.size);

	// 按子项编号定位叶序，不能直接拿设备号索引节点数组。
	for (i = 0; i < bucket->h.size; i++) {
		if (bucket->h.items[i] == item)
			break;
	}
	// 未找到时不修改任何节点。
	if (i == bucket->h.size)
		return 0;
	
	// 叶序转换成节点号后才能读出旧权重。
	node = crush_calc_tree_node(i);
	diff = weight - bucket->node_weights[node];
	bucket->node_weights[node] = weight;
	// 桶头总重按同一差额变化。
	bucket->h.weight += diff;

	// 只更新祖先，兄弟子树没有包含被改动的叶子。
	for (j=1; j<depth; j++) {
		node = parent(node);
		bucket->node_weights[node] += diff;
	}

	return diff;
}

// 修改旧式抽签权重后重新计算整桶的签长。
int crush_adjust_straw_bucket_item_weight(struct crush_map *map,
					  struct crush_bucket_straw *bucket,
					  int item, int weight)
{
	unsigned idx;
	int diff;
        int r;

	// 在原始编号顺序中定位要更新的权重。
	for (idx = 0; idx < bucket->h.size; idx++)
		if (bucket->h.items[idx] == item)
			break;
	// 缺项时直接返回零，省去重算。
	if (idx == bucket->h.size)
		return 0;

	// 保存差额后更新单重及总重。
	diff = weight - bucket->item_weights[idx];
	bucket->item_weights[idx] = weight;
	bucket->h.weight += diff;

	// 单项改变可能影响其他项的签长。
	r = crush_calc_straw(map, bucket);
        // 计算失败时返回错误码，已改的权重不会回退。
        if (r < 0)
                return r;

	return diff;
}

// 调整 straw2 基础权重，映射时仍可能读到位置专用权重。
int crush_adjust_straw2_bucket_item_weight(struct crush_map *map,
					   struct crush_bucket_straw2 *bucket,
					   int item, int weight)
{
	unsigned idx;
	int diff;

	// 选择首个编号匹配的数组位置。
	for (idx = 0; idx < bucket->h.size; idx++)
		if (bucket->h.items[idx] == item)
			break;
	// 缺项按零变化量返回。
	if (idx == bucket->h.size)
		return 0;

	// 只需修正这一项及桶头总重。
	diff = weight - bucket->item_weights[idx];
	bucket->item_weights[idx] = weight;
	bucket->h.weight += diff;

	return diff;
}

// 分派调权并返回变化量，正常降权也能产生负返回值。
int crush_bucket_adjust_item_weight(struct crush_map *map,
				    struct crush_bucket *b,
				    int item, int weight)
{
	switch (b->alg) {
	case CRUSH_BUCKET_UNIFORM:
		// 共享单重使变化范围扩大到整桶。
		return crush_adjust_uniform_bucket_item_weight((struct crush_bucket_uniform *)b,
							     item, weight);
	case CRUSH_BUCKET_LIST:
		// 列表从目标位置起修正前缀和。
		return crush_adjust_list_bucket_item_weight((struct crush_bucket_list *)b,
							    item, weight);
	case CRUSH_BUCKET_TREE:
		// 树按祖先链传播差值。
		return crush_adjust_tree_bucket_item_weight((struct crush_bucket_tree *)b,
							    item, weight);
	case CRUSH_BUCKET_STRAW:
		// 旧式签长重算还可能返回分配错误。
		return crush_adjust_straw_bucket_item_weight(map,
							     (struct crush_bucket_straw *)b,
							     item, weight);
	case CRUSH_BUCKET_STRAW2:
		// straw2 直接返回基础权重差。
		return crush_adjust_straw2_bucket_item_weight(map,
							      (struct crush_bucket_straw2 *)b,
							     item, weight);
	default:
		// 未知算法的返回值与减重一个定点单位相同。
		return -1;
	}
}

/************************************************/

// 递归统计子桶总重和设备数量，决定是否更新共享单重。
static int crush_reweight_uniform_bucket(struct crush_map *map, struct crush_bucket_uniform *bucket)
{
	unsigned i;
	unsigned sum = 0, n = 0, leaves = 0;

	// 每项按编号符号区分子桶和直接设备。
	for (i = 0; i < bucket->h.size; i++) {
		int id = bucket->h.items[i];
		// 只有子桶参与平均权重计算。
		if (id < 0) {
			struct crush_bucket *c = map->buckets[-1-id];
			// 先重算子桶，此处不检查递归返回值。
			crush_reweight_bucket(map, c);

			// 当前累计值越界时停止，已处理的子桶不会回退。
			if (crush_addition_is_unsafe(sum, c->weight))
                                return -ERANGE;

			sum += c->weight;
			n++;
		} else {
			// 设备只参与数量比较，沿用共享权重。
			leaves++;
		}
	}

	// 子桶严格占多数才取其整数平均权重，平局保留原单重。
	if (n > leaves)
		bucket->item_weight = sum / n;  // more bucket children than leaves, average!
	// 最终所有成员都按同一单重计入。
	bucket->h.weight = bucket->item_weight * bucket->h.size;

	return 0;
}

// 自底向上刷新列表单重和桶重，此路径没有重建前缀和。
static int crush_reweight_list_bucket(struct crush_map *map, struct crush_bucket_list *bucket)
{
	unsigned i;

	// 舍弃旧总重，重新累计所有直接子项。
	bucket->h.weight = 0;
	for (i = 0; i < bucket->h.size; i++) {
		int id = bucket->h.items[i];
		// 设备沿用本地权重，子桶则从图中取回总重。
		if (id < 0) {
			struct crush_bucket *c = map->buckets[-1-id];
			// 不传播下层返回码，直接读取递归后的权重字段。
			crush_reweight_bucket(map, c);
			bucket->item_weights[i] = c->weight;
		}

		// 溢出时桶头只含之前成功累加的部分。
		if (crush_addition_is_unsafe(bucket->h.weight, bucket->item_weights[i]))
                        return -ERANGE;

		bucket->h.weight += bucket->item_weights[i];
	}

	return 0;
}

// 重算树的叶权重和桶重，此处没有沿父链更新内部节点。
static int crush_reweight_tree_bucket(struct crush_map *map, struct crush_bucket_tree *bucket)
{
	unsigned i;

	bucket->h.weight = 0;
	// 逐个叶序换算节点号，避开内部节点。
	for (i = 0; i < bucket->h.size; i++) {
		int node = crush_calc_tree_node(i);
		int id = bucket->h.items[i];
		// 只有负编号引用的子桶需要向下递归。
		if (id < 0) {
			struct crush_bucket *c = map->buckets[-1-id];
			// 递归结果未检查，随后复制子桶当前总重。
			crush_reweight_bucket(map, c);
			bucket->node_weights[node] = c->weight;
		}

		// 在加入本叶之前检查三十二位累计上界。
		if (crush_addition_is_unsafe(bucket->h.weight, bucket->node_weights[node]))
                        return -ERANGE;

		bucket->h.weight += bucket->node_weights[node];


	}

	return 0;
}

// 重算旧式抽签桶的成员权重，并据此重新生成签长。
static int crush_reweight_straw_bucket(struct crush_map *map, struct crush_bucket_straw *bucket)
{
	unsigned i;

	// 清空旧和后按原顺序遍历所有成员。
	bucket->h.weight = 0;
	for (i = 0; i < bucket->h.size; i++) {
		int id = bucket->h.items[i];
		// 叶设备保留原重，子桶要重新汇总。
		if (id < 0) {
			struct crush_bucket *c = map->buckets[-1-id];
			// 忽略下层状态，使用递归后可见的桶重。
			crush_reweight_bucket(map, c);
			bucket->item_weights[i] = c->weight;
		}

                // 本层累计越界直接返回，不再更新签长。
                if (crush_addition_is_unsafe(bucket->h.weight, bucket->item_weights[i]))
                        return -ERANGE;

                bucket->h.weight += bucket->item_weights[i];
	}
	// 这里没有传递签长重算的错误码。
	crush_calc_straw(map, bucket);

	return 0;
}

// 在 straw2 层次中由子桶向父桶回填基础权重。
static int crush_reweight_straw2_bucket(struct crush_map *map, struct crush_bucket_straw2 *bucket)
{
	unsigned i;

	// 从零累计，避免重复调用时叠加原总重。
	bucket->h.weight = 0;
	for (i = 0; i < bucket->h.size; i++) {
		int id = bucket->h.items[i];
		// 负编号按槽号找到子桶，非负设备保留本项权重。
		if (id < 0) {
			struct crush_bucket *c = map->buckets[-1-id];
			// 未检查递归返回值，随后读取的是子桶当前字段。
			crush_reweight_bucket(map, c);
			bucket->item_weights[i] = c->weight;
		}

                // 当前层溢出会留下已更新的成员和部分总重。
                if (crush_addition_is_unsafe(bucket->h.weight, bucket->item_weights[i]))
                        return -ERANGE;

                bucket->h.weight += bucket->item_weights[i];
	}

	return 0;
}

// 从给定桶开始递归汇总，调用方须确保引用有效且无环。
int crush_reweight_bucket(struct crush_map *map, struct crush_bucket *b)
{
	switch (b->alg) {
	case CRUSH_BUCKET_UNIFORM:
		// 等权路径先决定是否重新取平均值。
		return crush_reweight_uniform_bucket(map, (struct crush_bucket_uniform *)b);
	case CRUSH_BUCKET_LIST:
		// 列表路径更新单项与总重。
		return crush_reweight_list_bucket(map, (struct crush_bucket_list *)b);
	case CRUSH_BUCKET_TREE:
		// 树路径按叶节点索引读取权重。
		return crush_reweight_tree_bucket(map, (struct crush_bucket_tree *)b);
	case CRUSH_BUCKET_STRAW:
		// 旧式抽签还要刷新签长表。
		return crush_reweight_straw_bucket(map, (struct crush_bucket_straw *)b);
	case CRUSH_BUCKET_STRAW2:
		// straw2 只需汇总基础权重。
		return crush_reweight_straw2_bucket(map, (struct crush_bucket_straw2 *)b);
	default:
		// 未知算法无法解释成员权重的存放方式。
		return -1;
	}
}

// 为采用 straw2 布局的桶一次分配按输出位置区分的覆盖参数。
struct crush_choose_arg *crush_make_choose_args(struct crush_map *map, int num_positions)
{
  int b;
  int sum_bucket_size = 0;
  int bucket_count = 0;
  // 第一遍统计实际桶数和子项总数，用于计算连续内存布局。
  for (b = 0; b < map->max_buckets; b++) {
    // 空槽只需参数表入口，不占权重和编号空间。
    if (map->buckets[b] == 0)
      continue;
    sum_bucket_size += map->buckets[b]->size;
    bucket_count++;
  }
  dprintk("sum_bucket_size %d max_buckets %d bucket_count %d\n",
          sum_bucket_size, map->max_buckets, bucket_count);
  // 每槽一个参数头，每个实桶按位置复制权重，编号仅复制一次。
  int size = (sizeof(struct crush_choose_arg) * map->max_buckets +
              sizeof(struct crush_weight_set) * bucket_count * num_positions +
              sizeof(__u32) * sum_bucket_size * num_positions + // weights
              sizeof(__s32) * sum_bucket_size); // ids
  // 分配结果直接用于切分各区，这里没有空指针返回分支。
  char *space = malloc(size);
  struct crush_choose_arg *arg = (struct crush_choose_arg *)space;
  // 跳过整张稀疏参数表后才是紧排的权重集描述符。
  struct crush_weight_set *weight_set = (struct crush_weight_set *)(arg + map->max_buckets);
  // 描述符之后存放每个位置的实际权重值。
  __u32 *weights = (__u32 *)(weight_set + bucket_count * num_positions);
  char *weight_set_ends __attribute__((unused)) = (char*)weights;
  // 所有位置共用一份替代编号数组。
  __s32 *ids = (__s32 *)(weights + sum_bucket_size * num_positions);
  char *weights_end __attribute__((unused)) = (char *)ids;
  char *ids_end __attribute__((unused)) = (char *)(ids + sum_bucket_size);
  // 校验各区总长度与申请字节数一致。
  BUG_ON(space + size != ids_end);
  // 第二遍按原桶槽填表，保持与映射器下标一致。
  for (b = 0; b < map->max_buckets; b++) {
    if (map->buckets[b] == 0) {
      // 空槽清零，避免误用未初始化的覆盖指针。
      memset(&arg[b], '\0', sizeof(struct crush_choose_arg));
      continue;
    }
    // 直接按 straw2 布局取成员权重，没有按算法分派。
    struct crush_bucket_straw2 *bucket = (struct crush_bucket_straw2 *)map->buckets[b];

    int position;
    // 每个位置先复制相同的基础权重，之后可以独立修改。
    for (position = 0; position < num_positions; position++) {
      memcpy(weights, bucket->item_weights, sizeof(__u32) * bucket->h.size);
      // 描述符记录当前切片起点和子项数。
      weight_set[position].weights = weights;
      weight_set[position].size = bucket->h.size;
      dprintk("moving weight %d bytes forward\n", (int)((weights + bucket->h.size) - weights));
      // 游标以权重元素为单位推进到下一个位置。
      weights += bucket->h.size;
    }
    // 将本桶所有位置的描述符交给对应参数槽。
    arg[b].weight_set = weight_set;
    arg[b].weight_set_positions = num_positions;
    // 跳过本桶已用的位置数，为下一个实桶留出起点。
    weight_set += position;

    // 初始替代编号与原编号一致，改变它会影响哈希输入。
    memcpy(ids, bucket->h.items, sizeof(__s32) * bucket->h.size);
    arg[b].ids = ids;
    arg[b].ids_size = bucket->h.size;
    ids += bucket->h.size;
  }
  // 各区游标都必须恰好抵达预先算出的边界。
  BUG_ON((char*)weight_set_ends != (char*)weight_set);
  BUG_ON((char*)weights_end != (char*)weights);
  BUG_ON((char*)ids != (char*)ids_end);
  return arg;
}

// 只释放本构造器返回的连续分配首址，各切片不能分别释放。
void crush_destroy_choose_args(struct crush_choose_arg *args)
{
  free(args);
}

/***************************/

/* methods to check for safe arithmetic operations */

// 判断两个无符号权重相加是否超出三十二位范围。
int crush_addition_is_unsafe(__u32 a, __u32 b)
{
	// 从上限先减去一个加数，避免检查表达式自身回绕。
	if ((((__u32)(-1)) - b) < a)
		return 1;
	else
		return 0;
}

// 按等权桶数量和单重的参数顺序检查乘法。
int crush_multiplication_is_unsafe(__u32  a, __u32 b)
{
	/* prevent division by zero */
        // 数量为零时直接接受，包括两个参数都为零的情况。
        if (!a)
                return 0;
	// 数量非零而单重为零时直接拒绝，两个参数的判断不对称。
	if (!b)
		return 1;
	// 单重非零后用除法求可容纳的最大数量。
	if ((((__u32)(-1)) / b) < a)
		return 1;
	else
		return 0;
}

/***************************/

/* methods to configure crush_map */

// 恢复旧式选择参数，供需要保持历史放置行为的图使用。
void set_legacy_crush_map(struct crush_map *map) {
  /* initialize legacy tunable values */
  // 允许在本桶内重试，并启用后备排列搜索。
  map->choose_local_tries = 2;
  map->choose_local_fallback_tries = 5;
  // 这里记录重试次数，普通映射器还会加上首次尝试。
  map->choose_total_tries = 19;
  // 保留旧式叶子递归和副本编号传递策略。
  map->chooseleaf_descend_once = 0;
  map->chooseleaf_vary_r = 0;
  map->chooseleaf_stable = 0;
  // 旧式签长保留同权组的特殊计数方式。
  map->straw_calc_version = 0;

  // by default, use legacy types, and also exclude tree,
  // since it was buggy.
  // 兼容集合只含等权、列表和旧式抽签。
  map->allowed_bucket_algs = CRUSH_LEGACY_ALLOWED_BUCKET_ALGS;
}

// 设置新建图的普通选择参数，此函数不改写签长版本和 MSR 参数。
void set_optimal_crush_map(struct crush_map *map) {
  // 关闭两种局部重试，失败后由外层重新选择。
  map->choose_local_tries = 0;
  map->choose_local_fallback_tries = 0;
  // 默认重试预算不包括首次尝试。
  map->choose_total_tries = 50;
  // 叶子递归默认只试一次，并引入上层选择轮次。
  map->chooseleaf_descend_once = 1;
  map->chooseleaf_vary_r = 1;
  // 稳定模式下递归选择从副本零开始。
  map->chooseleaf_stable = 1;
  // 允许使用 straw2，同时保留对旧式抽签桶的支持。
  map->allowed_bucket_algs = (
    (1 << CRUSH_BUCKET_UNIFORM) |
    (1 << CRUSH_BUCKET_LIST) |
    (1 << CRUSH_BUCKET_STRAW) |
    (1 << CRUSH_BUCKET_STRAW2));
}
