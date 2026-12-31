
#ifndef __LIBCEPHFS_PROXY_LIST_H__
#define __LIBCEPHFS_PROXY_LIST_H__

#include "proxy.h"

// 静态初始化时两个方向都指向哨兵，空表无需额外分配节点。
#define LIST_INIT(_list) { _list, _list }

// 通过嵌入字段的偏移从链表节点找回所属对象。
#define list_entry(_ptr, _type, _field) container_of(_ptr, _type, _field)

// 直接取首对象前须排除空表，哨兵本身没有宿主对象。
#define list_first_entry(_list, _type, _field) \
	list_entry((_list)->next, _type, _field)

// 尾节点对应最后追加的记录，配置失败时据此撤回本次变更。
#define list_last_entry(_list, _type, _field) \
	list_entry((_list)->prev, _type, _field)

// 沿同一嵌入字段前进，抵达哨兵后只能用字段地址判断结束。
#define list_next_entry(_ptr, _field) \
	list_first_entry(&_ptr->_field, __typeof(*_ptr), _field)

// 每轮结束还要从当前对象取后继，循环体不能释放或重置当前节点。
#define list_for_each_entry(_ptr, _list, _field)                      \
	for (_ptr = list_first_entry(_list, __typeof(*_ptr), _field); \
	     &_ptr->_field != _list; _ptr = list_next_entry(_ptr, _field))

// 运行时建立自环，既可用作表头，也可表示已摘下的节点。
static inline void list_init(list_t *list)
{
	list->next = list;
	list->prev = list;
}

// 首指针回到表头就没有业务节点。
static inline bool list_empty(list_t *list)
{
	return list->next == list;
}

// 调用方保证前后节点相邻，并在共享链表上自行串行化修改。
static inline void list_add_between(list_t *item, list_t *prev, list_t *next)
{
	// 先让新节点记住两侧邻居。
	item->next = next;
	item->prev = prev;
	// 再让两个邻居分别通过正向和反向指针找到它。
	prev->next = item;
	next->prev = item;
}

// 插到哨兵之后，下一次取首项会先看到新节点。
static inline void list_add(list_t *item, list_t *list)
{
	list_add_between(item, list, list->next);
}

// 插到哨兵之前，保留已有节点的遍历顺序。
static inline void list_add_tail(list_t *item, list_t *list)
{
	list_add_between(item, list->prev, list);
}

// 仅让相邻节点绕过当前项，当前项仍保留旧指针。
static inline void list_del(list_t *list)
{
	list->next->prev = list->prev;
	list->prev->next = list->next;
}

// 摘除后恢复自环，节点不再指向原表中的对象。
static inline void list_del_init(list_t *list)
{
	list_del(list);
	list_init(list);
}

// 从原位置摘除再插入目标表头部。
static inline void list_move(list_t *item, list_t *list)
{
	list_del(item);
	list_add(item, list);
}

// 将节点移到目标表尾，工作线程借此从活动队列转入待回收队列。
static inline void list_move_tail(list_t *item, list_t *list)
{
	list_del(item);
	list_add_tail(item, list);
}

// 把非空源表的全部业务节点接到目标间隙，内部次序不变。
static inline void list_splice_between(list_t *src, list_t *prev, list_t *next)
{
	list_t *first, *last;

	// 只取首尾，排除源哨兵。
	first = src->next;
	last = src->prev;

	// 把首节点接到目标前驱之后。
	first->prev = prev;
	prev->next = first;

	// 把尾节点接到目标后继之前，源哨兵仍需另行重置。
	last->next = next;
	next->prev = last;
}

// 整段前插后不能直接复用原表头。
static inline void list_splice(list_t *src, list_t *dst)
{
	// 空表的首尾都是哨兵，不能作为业务节点接入。
	if (!list_empty(src)) {
		list_splice_between(src, dst, dst->next);
	}
}

// 整段追加到目标尾部，保留目标原有前缀。
static inline void list_splice_tail(list_t *src, list_t *dst)
{
	// 只有源表含业务节点才改动目标尾指针。
	if (!list_empty(src)) {
		list_splice_between(src, dst->prev, dst);
	}
}

// 将源节点移到目标头部并留下可复用的空表。
static inline void list_splice_init(list_t *src, list_t *dst)
{
	if (!list_empty(src)) {
		list_splice_between(src, dst, dst->next);
		// 移交完成后断开源哨兵对已转移节点的引用。
		list_init(src);
	}
}

// 将源节点追加到目标尾部并清空源表。
static inline void list_splice_tail_init(list_t *src, list_t *dst)
{
	if (!list_empty(src)) {
		list_splice_between(src, dst->prev, dst);
		// 重建自环使下一次判空反映移交后的状态。
		list_init(src);
	}
}

#endif
