# Ceph 阅读资料

静态走读基线为 [d84db77f9a](https://github.com/JeffPhoneix/mastering-storage-ceph/tree/d84db77f9a42469e60211f8808a3db04dd3605bc)。源码链接指向本阅读分支，点击图片可放大。

[系统交互](../reading-code-guides/images/map.svg) · [独立组件图目录](../reading-code-guides/architecture.md#roles) · [分层总览](../reading-code-guides/images/layers.svg) · [源码判断索引](../reading-code-guides/architecture.md#questions) · [对象寿命](../reading-code-guides/classes.md)

**先区分对象、文件和镜像。** 对象写从 RADOS 找到负责的 PG，文件名和目录权威归 MDS，块镜像由 librbd 映射成对象操作。MON 给出集群地图，MGR 的策略可以请求变更。两者都不转送普通对象写的载荷。

覆盖 30 章中的 16 类角色。复用现有模块入口与源码摘录。角色按职责划分，可选路径以源码注册与配置为准。未运行服务、构建项目或推断生产环境状态。修改源码后先校验导读目录的 `source_refs.json`，再检查关联图与文中的判断。
