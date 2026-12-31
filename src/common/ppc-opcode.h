/*
/* Copyright (C) 2017 International Business Machines Corp.
 * All rights reserved.
 *
 * This program is free software; you can redistribute it and/or
 * modify it under the terms of either:
 *
 *  a) the GNU General Public License as published by the Free Software
 *     Foundation; either version 2 of the License, or (at your option)
 *     any later version, or
 *  b) the Apache License, Version 2.0
 */
#ifndef __OPCODES_H
#define __OPCODES_H

// 从最低位按零编号，两个通用寄存器的五位编号分别左移 16 位和 11 位。
#define __PPC_RA(a)		(((a) & 0x1f) << 16)
#define __PPC_RB(b)		(((b) & 0x1f) << 11)
// VSX 编号的低五位沿用寄存器字段，最高位另放到指令位 2。
#define __PPC_XA(a)		((((a) & 0x1f) << 16) | (((a) & 0x20) >> 3))
// 第二个源寄存器的扩展位放到指令位 1。
#define __PPC_XB(b)		((((b) & 0x1f) << 11) | (((b) & 0x20) >> 4))
// 源或目标编号的低五位左移二十一位，扩展位落到最低位。
#define __PPC_XS(s)		((((s) & 0x1f) << 21) | (((s) & 0x20) >> 5))
// 读出与写入方向共用同一寄存器字段布局。
#define __PPC_XT(s)		__PPC_XS(s)
// 三个向量操作数各自编码后合并，供多项式乘加指令使用。
#define VSX_XX3(t, a, b)	(__PPC_XT(t) | __PPC_XA(a) | __PPC_XB(b))
// 搬运指令只需一个扩展寄存器字段，其余两处按通用寄存器编码。
#define VSX_XX1(s, a, b)	(__PPC_XS(s) | __PPC_RA(a) | __PPC_RB(b))

// 两个多项式乘加操作码分别选择字和双字宽度，寄存器字段由调用点补入。
#define PPC_INST_VPMSUMW	0x10000488
#define PPC_INST_VPMSUMD	0x100004c8
// 这对操作码区分从向量标量寄存器读出双字和向其中写入双字。
#define PPC_INST_MFVSRD		0x7c000066
#define PPC_INST_MTVSRD		0x7c000166

// 将操作码与三个寄存器字段合并，直接输出一条三十二位指令。
#define VPMSUMW(t, a, b)	.long PPC_INST_VPMSUMW | VSX_XX3((t), a, b)
// CRC 折叠阶段使用双字多项式乘加组合各段余数。
#define VPMSUMD(t, a, b)	.long PPC_INST_VPMSUMD | VSX_XX3((t), a, b)
// 向量编号加三十二映射到 VSX 高半区，再把双字取到通用寄存器。
#define MFVRD(a, t)		.long PPC_INST_MFVSRD | VSX_XX1((t)+32, a, 0)
// 反向搬运将通用寄存器中的值送入指定向量寄存器，未使用的字段置零。
#define MTVRD(t, a)		.long PPC_INST_MTVSRD | VSX_XX1((t)+32, a, 0)

#endif
