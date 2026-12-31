#ifdef __KERNEL__
# include <linux/slab.h>
# include <linux/crush/crush.h>
#else
# include "crush_compat.h"
# include "crush.h"
#endif

// 将算法编号转成图文本使用的名称，未知编号保留明确的占位名。
const char *crush_bucket_alg_name(int alg)
{
	switch (alg) {
	case CRUSH_BUCKET_UNIFORM: return "uniform";
	case CRUSH_BUCKET_LIST: return "list";
	case CRUSH_BUCKET_TREE: return "tree";
	case CRUSH_BUCKET_STRAW: return "straw";
	case CRUSH_BUCKET_STRAW2: return "straw2";
	default: return "unknown";
	}
}

/**
 * crush_get_bucket_item_weight - Get weight of an item in given bucket
 * @b: bucket pointer
 * @p: item index in bucket
 */
// 按桶内位置读取基础定点权重，不应用按池传入的覆盖表。
int crush_get_bucket_item_weight(const struct crush_bucket *b, int p)
{
	// 负位置转换后也会被挡住，越界与实际零权重都返回零。
	if ((__u32)p >= b->size)
		return 0;

	// 公共桶头之后的权重布局由算法决定。
	switch (b->alg) {
	case CRUSH_BUCKET_UNIFORM:
		// 等权桶只存一份单重。
		return ((struct crush_bucket_uniform *)b)->item_weight;
	case CRUSH_BUCKET_LIST:
		// 列表取本项权重，不取包含前面各项的累计值。
		return ((struct crush_bucket_list *)b)->item_weights[p];
	case CRUSH_BUCKET_TREE:
		// 树的奇数节点对应叶子，子项位置不能直接索引节点表。
		return ((struct crush_bucket_tree *)b)->node_weights[crush_calc_tree_node(p)];
	case CRUSH_BUCKET_STRAW:
		// 签长用于抽取，查询仍返回构造时保存的权重。
		return ((struct crush_bucket_straw *)b)->item_weights[p];
	case CRUSH_BUCKET_STRAW2:
		// 即使存在位置专用参数，这里也只读桶内数组。
		return ((struct crush_bucket_straw2 *)b)->item_weights[p];
	}
	// 未知布局没有可读的单项权重。
	return 0;
}

// 等权桶的共享单重内嵌在桶体中，只需先释放编号表。
void crush_destroy_bucket_uniform(struct crush_bucket_uniform *b)
{
	kfree(b->h.items);
	kfree(b);
}

// 列表的单重、前缀和与编号分别分配，均由桶持有。
void crush_destroy_bucket_list(struct crush_bucket_list *b)
{
	kfree(b->item_weights);
	kfree(b->sum_weights);
	kfree(b->h.items);
	kfree(b);
}

// 树的叶编号表和整棵树的节点权重表分别回收。
void crush_destroy_bucket_tree(struct crush_bucket_tree *b)
{
	kfree(b->h.items);
	kfree(b->node_weights);
	kfree(b);
}

// 旧式抽签还要回收由权重推算出的签长数组。
void crush_destroy_bucket_straw(struct crush_bucket_straw *b)
{
	kfree(b->straws);
	kfree(b->item_weights);
	kfree(b->h.items);
	kfree(b);
}

// straw2 只持有基础权重和编号，外部覆盖表另有所有者。
void crush_destroy_bucket_straw2(struct crush_bucket_straw2 *b)
{
	kfree(b->item_weights);
	kfree(b->h.items);
	kfree(b);
}

// 按公共头恢复实际布局，仅销毁该桶，不沿编号递归销毁子桶。
void crush_destroy_bucket(struct crush_bucket *b)
{
	// 调用方须传入有效桶，未知算法没有通用释放分支。
	switch (b->alg) {
	case CRUSH_BUCKET_UNIFORM:
		// 回收等权桶的编号表和桶体。
		crush_destroy_bucket_uniform((struct crush_bucket_uniform *)b);
		break;
	case CRUSH_BUCKET_LIST:
		// 连同列表前缀和一起释放。
		crush_destroy_bucket_list((struct crush_bucket_list *)b);
		break;
	case CRUSH_BUCKET_TREE:
		// 按树布局释放内部节点存储。
		crush_destroy_bucket_tree((struct crush_bucket_tree *)b);
		break;
	case CRUSH_BUCKET_STRAW:
		// 旧式桶需要额外释放签长表。
		crush_destroy_bucket_straw((struct crush_bucket_straw *)b);
		break;
	case CRUSH_BUCKET_STRAW2:
		// 新式桶没有签长表。
		crush_destroy_bucket_straw2((struct crush_bucket_straw2 *)b);
		break;
	}
}

/**
 * crush_destroy - Destroy a crush_map
 * @map: crush_map pointer
 */
// 释放图拥有的全部桶与规则，调用方应先结束对这张图的访问。
void crush_destroy(struct crush_map *map)
{
	/* buckets */
	// 空图可能从未分配桶表。
	if (map->buckets) {
		__s32 b;
		// 按槽而非沿父子关系遍历，共享子桶也只在自己的槽中销毁。
		for (b = 0; b < map->max_buckets; b++) {
			// 自动扩容或删除都可能留下空槽。
			if (map->buckets[b] == NULL)
				continue;
			// 先释放具体桶，再释放存放指针的表。
			crush_destroy_bucket(map->buckets[b]);
		}
		kfree(map->buckets);
	}

	/* rules */
	// 规则表独立于桶表，即使没有桶也可能需要回收。
	if (map->rules) {
		__u32 b;
		// 空规则槽可交给支持空指针的释放函数。
		for (b = 0; b < map->max_rules; b++)
			crush_destroy_rule(map->rules[b]);
		kfree(map->rules);
	}

// 用户态还要回收单独分配的选择次数统计数组。
#ifndef __KERNEL__
	kfree(map->choose_tries);
#endif
	// 所有从图头可达的自有分配释放后才能回收图头。
	kfree(map);
}

// 规则头与步骤区同属一次分配，空槽也可以传入。
void crush_destroy_rule(struct crush_rule *rule)
{
	kfree(rule);
}
