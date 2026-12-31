// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2008 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_CRUSH_GRAMMAR_H
#define CEPH_CRUSH_GRAMMAR_H

//#define BOOST_SPIRIT_DEBUG

#ifdef USE_BOOST_SPIRIT_OLD_HDR
#include <boost/spirit/core.hpp>
#include <boost/spirit/tree/ast.hpp>
#include <boost/spirit/tree/tree_to_xml.hpp>
#else
#define BOOST_SPIRIT_USE_OLD_NAMESPACE
#include <boost/spirit/include/classic_core.hpp>
#include <boost/spirit/include/classic_ast.hpp>
#include <boost/spirit/include/classic_tree_to_xml.hpp>
#endif
using namespace boost::spirit;

// 将 CRUSH 图文本解析成带标签的语法树，名称解析和范围检查交给 CrushCompiler。
struct crush_grammar : public boost::spirit::grammar<crush_grammar>
{
  // 这些编号用于识别语法树节点，与写入规则的操作码分开。
  enum {
    // 三种整数标签分别保留可选负号、纯数字和必带负号的语法。
    _int = 1,
    _posint,
    _negint,
    _name,
    // 设备声明和层级声明进入不同的名称表。
    _device,
    _bucket_type,
    // 桶内各属性分开标记，便于编译器按子节点种类读取。
    _bucket_id,
    _bucket_alg,
    _bucket_hash,
    _bucket_item,
    _bucket,
    // 从起点到输出的步骤分别标记，编译时按原顺序写入规则。
    _step_take,
    _step_set_chooseleaf_tries,
    _step_set_chooseleaf_vary_r,
    _step_set_chooseleaf_stable,
    _step_set_choose_tries,
    _step_set_choose_local_tries,
    _step_set_choose_local_fallback_tries,
    _step_set_msr_descents,
    _step_set_msr_collision_tries,
    // 区分只选指定层、递归选叶和多步重试三种指令。
    _step_choose,
    _step_chooseleaf,
    _step_choose_msr,
    _step_emit,
    // 外层步骤节点包住一条具体指令。
    _step,
    _crushrule,
    // 将单个权重向量与按输出位置排列的向量集合区分开。
    _weight_set_weights,
    _weight_set,
    // 替代编号、单桶参数和整组参数分别成层。
    _choose_arg_ids,
    _choose_arg,
    _choose_args,
    // 整图作为解析根，参数声明也有独立标签。
    _crushmap,
    _tunable,
  };

  // 依照扫描器类型实例化一套可相互引用的语法规则。
  template <typename ScannerT>
  struct definition
  {
    // 带符号整数可表达相对副本数和替代编号。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>,boost::spirit::parser_tag<_int> >      integer;
    // 纯数字形式也允许零。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_posint> >      posint;
    // 桶编号在词法上必须带负号。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_negint> >      negint;
    // 名称在语法树中保留为一个完整词元。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_name> >      name;

    // 图级参数由参数名和数值组成。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_tunable> >      tunable;

    // 设备声明可附带设备类。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_device> >      device;

    // 类型声明将层级编号关联到名称。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_bucket_type> >    bucket_type;

    // 一个桶可以声明按设备类区分的编号。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_bucket_id> >      bucket_id;
    // 算法名称留待编译阶段解释。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_bucket_alg> >     bucket_alg;
    // 哈希属性可使用编号或具名算法。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_bucket_hash> >    bucket_hash;
    // 成员节点携带可选的权重和位置。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_bucket_item> >    bucket_item;
    // 桶节点将类型、名称与内部属性组织在一起。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_bucket> >      bucket;

    // 起点步骤可带设备类约束。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_step_take> >      step_take;
    // 规则内覆盖普通选择尝试总数。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_step_set_choose_tries> >    step_set_choose_tries;
    // 指定同桶重选预算。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_step_set_choose_local_tries> >    step_set_choose_local_tries;
    // 单独指定后备排列搜索预算。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_step_set_choose_local_fallback_tries> >    step_set_choose_local_fallback_tries;
    // 限定下降到设备时的尝试次数。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_step_set_chooseleaf_tries> >    step_set_chooseleaf_tries;
    // 控制向选叶过程传入的轮次。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_step_set_chooseleaf_vary_r> >    step_set_chooseleaf_vary_r;
    // 指定是否按稳定方式递归选叶。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_step_set_chooseleaf_stable> >    step_set_chooseleaf_stable;
    // 多步重试的整体下降预算。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_step_set_msr_descents> >    step_set_msr_descents;
    // 多步重试中当前层的碰撞预算。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_step_set_msr_collision_tries> >    step_set_msr_collision_tries;
    // 选择指定类型的成员。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_step_choose> >    step_choose;
    // 选定故障域后继续选其中的叶子。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_step_chooseleaf> >      step_chooseleaf;
    // 多步选择由规则类型提供输出模式。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_step_choose_msr> >      step_choose_msr;
    // 输出当前选择，不另带参数。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_step_emit> >      step_emit;
    // 每个步骤包装一条带具体标签的指令。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_step> >      step;
    // 规则节点收集规则头及有序步骤。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_crushrule> >      crushrule;
    // 一个输出位置使用的全部成员权重。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_weight_set_weights> >     weight_set_weights;
    // 多个输出位置按声明顺序组成权重集。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_weight_set> >     weight_set;
    // 替代编号按桶内子项顺序给出。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_choose_arg_ids> >     choose_arg_ids;
    // 单桶覆盖通过负桶号定位。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_choose_arg> >     choose_arg;
    // 同一索引下可以覆盖多个桶。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_choose_args> >     choose_args;

    // 顶层规则负责限定各类声明出现的阶段。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>, boost::spirit::parser_tag<_crushmap> >      crushmap;

    // 连接各级产生式，解析成功后由编译器消费对应标签。
    definition(crush_grammar const& /*self*/)
    {
      using boost::spirit::leaf_node_d;
      using boost::spirit::lexeme_d;
      using boost::spirit::str_p;
      using boost::spirit::ch_p;
      using boost::spirit::digit_p;
      using boost::spirit::alnum_p;
      using boost::spirit::real_p;

      // base types
      // 禁止在负号与数字之间跳过空白，并将整个整数收为一个叶节点。
      integer     =   leaf_node_d[ lexeme_d[
					    (!ch_p('-') >> +digit_p)
					    ] ];
      // 无符号形式至少需要一位数字。
      posint     =   leaf_node_d[ lexeme_d[ +digit_p ] ];
      // 带负号形式供桶号字段使用，数值是否合法还需后续核验。
      negint     =   leaf_node_d[ lexeme_d[ ch_p('-') >> +digit_p ] ];
      // 名称允许连字符、下划线和点，因而可完整保留设备名。
      name = leaf_node_d[ lexeme_d[ +( alnum_p || ch_p('-') || ch_p('_') || ch_p('.')) ] ];

      // tunables
      // 此处只约束参数值的形式，参数名由编译器识别。
      tunable = str_p("tunable") >> name >> posint;

      // devices
      // 设备编号和名称必填，类关键字与类名必须成对出现。
      device = str_p("device") >> posint >> name >> !( str_p("class") >> name );

      // bucket types
      // 先建立类型编号与名称的对应关系，桶和规则再按名称引用。
      bucket_type = str_p("type") >> posint >> name;

      // buckets
      // 同一桶可分别给出基础编号和设备类编号。
      bucket_id = str_p("id") >> negint >> !( str_p("class") >> name );
      // 算法按名称读取，语法层不枚举合法算法。
      bucket_alg = str_p("alg") >> name;
      // 哈希允许整数形式或固定名称。
      bucket_hash = str_p("hash") >> ( integer |
				       str_p("rjenkins1") );
      // 成员名后可以省略权重和位置，两者都给出时权重在前。
      bucket_item = str_p("item") >> name
				  >> !( str_p("weight") >> real_p )
				  >> !( str_p("pos") >> posint );
      // 桶头依次是类型名和桶名，桶体必须声明算法。
      bucket = name >> name >> '{' >> *bucket_id >> bucket_alg >> *bucket_hash >> *bucket_item >> '}';

      // rules
      // 起点可限定设备类，编译器负责查找相应的根。
      step_take = str_p("take") >> name >> !( str_p("class") >> name );
      // 以下普通选择参数各自占用一个规则步骤。
      step_set_choose_tries = str_p("set_choose_tries") >> posint;
      step_set_choose_local_tries = str_p("set_choose_local_tries") >> posint;
      step_set_choose_local_fallback_tries = str_p("set_choose_local_fallback_tries") >> posint;
      // 选叶预算与选择故障域的预算可以分别指定。
      step_set_chooseleaf_tries = str_p("set_chooseleaf_tries") >> posint;
      step_set_chooseleaf_vary_r = str_p("set_chooseleaf_vary_r") >> posint;
      step_set_chooseleaf_stable = str_p("set_chooseleaf_stable") >> posint;
      // 多步规则把全程重试与局部碰撞的次数分开设置。
      step_set_msr_descents = str_p("set_msr_descents") >> posint;
      step_set_msr_collision_tries = str_p("set_msr_collision_tries") >> posint;
      // 普通选择先声明输出模式，再给有符号数量和目标类型。
      step_choose = str_p("choose")
	>> ( str_p("indep") | str_p("firstn") )
	>> integer
	>> str_p("type") >> name;
      // 选叶沿用相同参数顺序，目标类型指明故障域。
      step_chooseleaf = str_p("chooseleaf")
	>> ( str_p("indep") | str_p("firstn") )
	>> integer
	>> str_p("type") >> name;
      // 多步选择没有单独的模式词，数量后直接接类型。
      step_choose_msr = str_p("choosemsr")
	>> integer
	>> str_p("type") >> name;
      // 输出步骤到关键字为止。
      step_emit = str_p("emit");
      // 公共前缀之后只匹配一种指令，编译器按内层标签分派。
      step = str_p("step") >> ( step_take |
				step_set_choose_tries |
				step_set_choose_local_tries |
				step_set_choose_local_fallback_tries |
				step_set_chooseleaf_tries |
				step_set_chooseleaf_vary_r |
				step_set_chooseleaf_stable |
				step_set_msr_descents |
				step_set_msr_collision_tries |
				step_choose |
				step_chooseleaf |
				step_choose_msr |
				step_emit );
      // 规则名可以省略，规则编号和类型仍然必填。
      crushrule = str_p("rule") >> !name >> '{'
				// 兼容旧文本使用的规则集关键字。
				>> (str_p("id") | str_p("ruleset")) >> posint
				// 类型限定为普通副本、纠删码或两种多步重试模式。
				>> str_p("type") >> ( str_p("replicated") | str_p("erasure") | str_p("msr_firstn") | str_p("msr_indep") )
				// 兼容旧版可选的大小字段。
				>> !(str_p("min_size") >> posint)
				>> !(str_p("max_size") >> posint)
			   // 至少需要一条步骤，语法匹配本身不保证能选到设备。
			   >> +step
			   >> '}';

      // 单组可解析任意数量的实数，编译器再核对是否与桶大小一致。
      weight_set_weights = str_p("[") >> *real_p >> str_p("]");
      // 外层数组的顺序对应输出位置，内层顺序对应子项。
      weight_set = str_p("weight_set") >> str_p("[")
				       >> *weight_set_weights
				       >> str_p("]");
      // 替代编号可带负号，数量由编译器对照桶长度检查。
      choose_arg_ids = str_p("ids") >> str_p("[") >> *integer >> str_p("]");
      // 单桶参数先指定桶号，权重集和替代编号均可省略。
      choose_arg = str_p("{") >> str_p("bucket_id") >> negint
			      >> !weight_set
			      >> !choose_arg_ids
			      >> str_p("}");
      // 参数组索引采用纯数字形式，组内可列出多个桶。
      choose_args = str_p("choose_args") >> posint >> str_p("{") >> *choose_arg >> str_p("}");

      // the whole crush map
      // 先读参数、设备和类型，再读桶与规则，最后读覆盖参数。
      crushmap = *(tunable | device | bucket_type) >> *(bucket | crushrule) >> *choose_args;
    }

    // 向解析器返回整图入口，调用方还要检查是否消费了全部输入。
    boost::spirit::rule<ScannerT, boost::spirit::parser_context<>,
			boost::spirit::parser_tag<_crushmap> > const&
    start() const { return crushmap; }
  };
};

#endif
