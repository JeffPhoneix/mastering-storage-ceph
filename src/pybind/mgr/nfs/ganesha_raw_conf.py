from typing import List, Dict, Any


# 解析器与写出器共用这个节点，保留同名子块及其先后顺序。
class RawBlock():
    # 构造普通配置块或只有一个值的 %url 指令。
    def __init__(self, block_name: str, blocks: List['RawBlock'] = [], values: Dict[str, Any] = {}):
        # 空字典重新分配，避免不同节点的参数写进同一个默认对象。
        if not values:  # workaround mutable default argument
            values = {}
        # 子块也需独立容器，否则递归追加会串到其他父块。
        if not blocks:  # workaround mutable default argument
            blocks = []
        # 普通块由解析器转成大写，指令保留 %url 拼写。
        self.block_name = block_name
        # 非空列表按引用保存，允许逐个追加 CLIENT 等重复块。
        self.blocks = blocks
        # 参数按名称索引，同名赋值只留下最后一次的值。
        self.values = values

    # 只在两个原始节点之间比较配置结构。
    def __eq__(self, other: Any) -> bool:
        if not isinstance(other, RawBlock):
            return False
        # 子块按列表顺序递归比较，参数字典只比较键值。
        return self.block_name == other.block_name and \
            self.blocks == other.blocks and \
            self.values == other.values

    def __repr__(self) -> str:
        return f'RawBlock({self.block_name!r}, {self.blocks!r}, {self.values!r})'
