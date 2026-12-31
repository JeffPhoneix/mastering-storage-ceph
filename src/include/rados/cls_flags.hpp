#pragma once

// 声明方法可能读对象，若执行后读计数增加却未声明此位，OSD 会返回 -EIO。
constexpr int CLS_METHOD_RD      = 0x1; /// method executes read operations
// 声明方法可能写对象，OSD 据此标记用户修改，并在执行后检查有无未声明的写入。
constexpr int CLS_METHOD_WR      = 0x2; /// method executes write operations
// 缓存分层时禁止将该调用代理到底层池，OSD 单独记录提升对象的要求。
constexpr int CLS_METHOD_PROMOTE = 0x8; /// method cannot be proxied to base tier