// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph distributed storage system
 *
 * (C) Copyright IBM Corporation 2022
 * Author: Martin Ohmacht <mohmacht@us.ibm.com>
 *
 * Based on the file ceph/src/erasure-code/ErasureCodeInterface.h
 * Copyright (C) 2013 Cloudwatt <libre.licensing@cloudwatt.com>
 * Author: Loic Dachary <loic@dachary.org>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 * 
 */

#ifndef CEPH_EXT_BLK_DEV_INTERFACE_H
#define CEPH_EXT_BLK_DEV_INTERFACE_H

/*! @file ExtBlkDevInterface.h
    @brief Interface provided by extended block device plugins

    Block devices with verdor specific capabilities rely on plugins implementing
    **ExtBlkDevInterface** to provide access to their capabilities.
    
    Methods returning an **int** return **0** on success and a
    negative value on error.
 */ 

#include <string>
#include <map>
#include <ostream>
#include <memory>
#include "osd/osd_types.h"
#ifdef __linux__
#include <sys/capability.h>
#else
typedef void *cap_t;
#endif

#include "common/PluginRegistry.h"

namespace ceph {
  // 一次设备查询同时返回逻辑和物理容量，调用方应以 get_state 的返回码判断快照是否有效。
  class ExtBlkDevState {
    // 逻辑设备对外提供的总字节数，可能超过实际物理容量。
    uint64_t logical_total=0;
    // 设备统计的逻辑剩余字节数，与 BlueStore 分配器的空闲计数分开维护。
    uint64_t logical_avail=0;
    // 插件归给当前卷或分区的物理总字节数。
    uint64_t physical_total=0;
    // 底层仍可用的物理字节数，限制 BlueStore 能上报的可用空间。
    uint64_t physical_avail=0;
  public:
    // 读取逻辑容量时保留设备对外呈现的大小。
    uint64_t get_logical_total(){return logical_total;}
    // 返回插件报告的逻辑余量，不按物理余量截断。
    uint64_t get_logical_avail(){return logical_avail;}
    // BlueStore 查询成功时用此值计入主设备容量。
    uint64_t get_physical_total(){return physical_total;}
    // BlueStore 取此值与分配器空闲字节数中的较小值。
    uint64_t get_physical_avail(){return physical_avail;}
    // 写入逻辑总字节数，例如 VDO 先把逻辑块数乘以块大小。
    void set_logical_total(uint64_t alogical_total){logical_total=alogical_total;}
    // 逻辑余量由插件计算，例如 VDO 从逻辑总块数扣除已用块后再换算。
    void set_logical_avail(uint64_t alogical_avail){logical_avail=alogical_avail;}
    // 按插件确定的设备范围记录物理容量，分区可只占整盘的一部分。
    void set_physical_total(uint64_t aphysical_total){physical_total=aphysical_total;}
    // 记录扣除占用后的物理余量，例如 VDO 还要扣除管理开销块。
    void set_physical_avail(uint64_t aphysical_avail){physical_avail=aphysical_avail;}
  };


  // 每个探测成功的设备持有自己的实例，后续状态和属性查询复用这次识别结果。
  class ExtBlkDevInterface {
  public:
    // 最后一个共享引用释放时允许具体实现清理设备资源。
    virtual ~ExtBlkDevInterface() {}

    // 工厂用逻辑设备名探测底层设备，初始化失败时丢弃候选实例。
    /**
     * Initialize the instance if device logdevname is supported
     *
     * Return 0 on success or a negative errno on error
     *
     * @param [in] logdevname name of device to check for support by this plugin
     * @return 0 on success or a negative errno on error.
     */
    virtual int init(const std::string& logdevname) = 0;

    // 返回实例持有的底层设备名，供探测成功时记录它与逻辑设备的映射。
    /**
     * Return the name of the underlying device detected by **init** method
     *
     * @return the name of the underlying device
     */
    virtual const std::string& get_devname() const = 0;

    // 按字节填充当前容量，查询失败时 BlueStore 改用块设备大小和分配器余量。
    /**
     * Provide status of underlying physical storage after compression
     *
     * Return 0 on success or a negative errno on error.
     *
     * @param [out] state current state of the undelying device
     * @return 0 on success or a negative errno on error.
     */
    virtual int get_state(ExtBlkDevState& state) = 0;

    // 在调用方已有的属性表中补充设备信息，VDO 和 FCM 都把前缀加在键名上。
    /**
     * Populate property map with meta data of device.
     *
     * @param [in] prefix prefix to be prepended to all map values by this method
     * @param [in,out] pm property map of the device, to be extended by attributes detected by this plugin
     * @return 0 on success or a negative errno on error.
     */
    virtual int collect_metadata(const std::string& prefix, std::map<std::string,std::string> *pm) = 0;

    // BlueStore 在 mkfs 探测成功时保存此标识，重开时用它核对当前识别出的插件。
    /**
     * Retrieve the identification string of the plugin.
     * This can be used to verify that proper plugin is loaded.
     * It is best if id is printable string.
     *
     * Return 0 on success or a negative errno on error.
     *
     * @param [out] id_str identification of current plugin
     * @return 0 on success or a negative errno on error.
     */
    virtual int get_plugin_id(std::string& id_str) = 0;

    // 将设备告警追加到已有列表，未实现告警的插件默认保留列表原状。
    /**
     * Retrieve alerts from the plugin, if any.
     * This function is used to give plugin a way to signal health warnings.
     *
     * @param [out] alerts append warnings here.
     */
    virtual void collect_alerts(osd_alert_list_t& alerts) {}
  };

  // 工厂通过输出引用交付实例，KernelDevice 持有它直到关闭设备。
  typedef std::shared_ptr<ExtBlkDevInterface> ExtBlkDevInterfaceRef;

  // 注册表保存插件工厂，预加载时可先汇总权限，探测具体设备时再创建实例。
  class ExtBlkDevPlugin : public Plugin {
  public:

    // 由基类保存上下文，工厂创建具体设备实例时继续传递它。
    explicit ExtBlkDevPlugin(CephContext *cct) : Plugin(cct) {}
    // 注册表可经 Plugin 基类指针销毁具体工厂。
    virtual ~ExtBlkDevPlugin() {}

    // 在空集合中声明需保留的许可位，插件自行按需启用并恢复生效位。
    /**
     * Indicate plugin-required capabilities in permitted set
     * If a plugin requires a capability to be active in the 
     * permitted set when invoked, it must indicate so by setting
     * the required flags in the cap_t structure passed into this method.
     * The cap_t structure is empty when passed into the method, and only the
     * method's modifications to the permitted set are used by ceph.
     * The plugin must elevate the capabilities into the effective
     * set at a later point when needed during the invocation of its
     * other methods, and is responsible to restore the effective set
     * before returning from the method
     *
     * @param [out] caps capability set indicating the necessary capabilities
     */
    virtual int get_required_cap_set(cap_t caps) = 0;

    // 仅在识别成功时交付已初始化的实例，失败后探测循环还会复用同一输出参数。
    /**
     * Factory method, creating ExtBlkDev instances
     *
     * @param [in] logdevname name of logic device, may be composed of physical devices
     * @param [out] ext_blk_dev object created on successful device support detection
     * @return 0 on success or a negative errno on error.
     */
    virtual int factory(const std::string& logdevname,
                        ExtBlkDevInterfaceRef& ext_blk_dev) = 0;
  };

}

#endif
