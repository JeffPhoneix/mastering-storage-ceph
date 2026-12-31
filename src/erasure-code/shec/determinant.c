// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Fujitsu Laboratories
 *
 * Author: Takanori Nakao <nakao.takanori@jp.fujitsu.com>
 * Author: Takeshi Miyamae <miyamae.takeshi@jp.fujitsu.com>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "galois.h"

void print_matrix(int *mat, int dim)
{
  int i, j;

  for (i=0; i<dim; i++) {
    for (j=0; j<dim; j++) {
      printf("%d ", mat[i*dim+j]);
    }
    printf("\n");
  }
}

// 对候选方阵做有限域消元，调用方用返回值是否为零筛选恢复方案。
int calc_determinant(int *matrix, int dim)
{
  // 行列式从乘法单位元开始累乘各轮主元。
  int i, j, k, *mat, det = 1, coeff_1, coeff_2, *row;

//  print_matrix(matrix, dim);

  // 在副本上消元，保留调用方按行存储的原始系数。
  mat = (int *)malloc(sizeof(int)*dim*dim);
  // 分配失败直接返回初值一，调用方无法据此区分内存不足与非零结果。
  if (mat == NULL) {
    printf("mat malloc err\n");
    goto out0;
  }
  // 按方阵阶数复制全部整数系数。
  memcpy((int *)mat, (int *)matrix, sizeof(int)*dim*dim);

  // 另备一行用于交换主元行。
  row = (int *)malloc(sizeof(int)*dim);
  // 行缓冲区分配失败时只需释放矩阵副本，返回值仍为初值。
  if (row == NULL) {
    printf("row malloc err\n");
    goto out1;
  }

  // 每轮固定一列，把对角线以下的同列系数消为零。
  for (i=0; i<dim; i++) {
    // 对角位置为零时不能直接相除，先在下方寻找非零主元。
    if (mat[i*dim+i] == 0) {
      for (k=i+1; k<dim; k++) {
	// 找到首个可用行便交换整行，特征为二的域中换行无需改变符号。
	if (mat[k*dim+i] != 0) {
	  memcpy((int *)row, (int *)&mat[k*dim], sizeof(int)*dim);
	  memcpy((int *)&mat[k*dim], (int *)&mat[i*dim], sizeof(int)*dim);
	  memcpy((int *)&mat[i*dim], (int *)row, sizeof(int)*dim);
	  break;
	}
      }
      // 下方也没有非零主元时方阵奇异，停止消元并走完整清理路径。
      if (k == dim) {
	det = 0;
	goto out2;
      }
    }
    // 归一化之前保存主元，以便恢复这次行缩放对行列式的影响。
    coeff_1 = mat[i*dim+i];
    // 前面的列已经消完，只需从当前列向右归一化。
    for (j=i; j<dim; j++) {
      // 此处字宽固定为八位，调用方配置的字宽没有传入该函数。
      mat[i*dim+j] = galois_single_divide(mat[i*dim+j], coeff_1, 8);
    }
    // 只消去主元下方的元素，无需求出完整逆矩阵。
    for (k=i+1; k<dim; k++) {
      // 当前列已经为零的行可跳过整行乘加。
      if (mat[k*dim+i] != 0) {
	// 保存消元倍数，避免首项归零后丢失其余各列所需的系数。
	coeff_2 = mat[k*dim+i];
	for (j=i; j<dim; j++) {
	  // 在八位有限域中用异或减去归一化主元行的相应倍数。
	  mat[k*dim+j] = mat[k*dim+j] ^ galois_single_multiply(mat[i*dim+j], coeff_2, 8);
	}
      }
    }
    // 累乘归一化前的主元，记录本轮对行列式的贡献。
    det = galois_single_multiply(det, coeff_1, 8);
  }
//  print_matrix(mat, dim);

// 正常结束和发现奇异矩阵都已分配行缓冲区。
out2:
  free(row);

// 释放矩阵副本，行缓冲区分配失败也从此处继续。
out1:
  free(mat);

// 所有出口共用当前累积值，分配错误没有独立错误码。
out0:
  return det;
}
