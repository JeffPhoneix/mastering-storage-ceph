-- 这五个字段决定日志展示顺序，只有 all.meta_load 参与均衡计算。
local metrics = {"auth.meta_load", "all.meta_load", "req_rate", "queue_len", "cpu_load_avg"}

-- Metric for balancing is the workload; also dumps metrics
-- 为本轮心跳收集到的每个 rank 算出可直接比较的负载值。
local function mds_load()
  -- pairs 会遍历键为 0 的首个 rank，循环内的 mds 指向当前 rank 的指标表。
  for rank, mds in pairs(mds) do
    local s = "MDS"..rank..": < "
    for _, metric in ipairs(metrics) do
      s = s..metric.."="..mds[metric].." "
    end
    -- 取全部元数据操作的加权负载，范围比仅统计权威子树的 auth.meta_load 更广。
    mds.load = mds["all.meta_load"]
    BAL_LOG(5, s.."> load="..mds.load)
  end
end

-- Shed load when you have load and your neighbor doesn't
-- 本轮只考虑向编号紧邻的下一个 rank 分担负载。
local function when()
  -- 后继不存在时直接保留全零目标，不回绕到 rank 0。
  if not mds[whoami+1] then
    -- i'm the last rank
    BAL_LOG(5, "when: not migrating! I am the last rank, nothing to spill to.");
    return false
  end
  -- whoami 是发起本次决策的本地 rank，两端都取本轮写入的 load。
  my_load = mds[whoami]["load"]
  his_load = mds[whoami+1]["load"]
  -- 本地与后继必须分别严格高于和低于阈值，任一端恰为 0.01 都不分流。
  if my_load > 0.01 and his_load < 0.01 then
    BAL_LOG(5, "when: migrating! my_load="..my_load.." hisload="..his_load)
    return true
  end
  BAL_LOG(5, "when: not migrating! my_load="..my_load.." hisload="..his_load)
  -- 即使更远的 rank 空闲，也不再向后查找。
  return false
end

-- Shed half your load to your neighbor
-- neighbor=whoami+2 because Lua tables are indexed starting at 1
-- Mantle 从 0 起按 rank 建表，所以上注的偏移量不适用，后继的键就是 whoami+1。
local function where(targets)
  -- 后继的目标量取本地加权负载的一半，具体能导出哪些子树由 MDBalancer 决定。
  targets[whoami+1] = mds[whoami]["load"]/2
  -- 返回的仍是传入的表，调用方直接使用原表中改写的值。
  return targets
end

-- MDBalancer 会校验目标项数等于集群中的 rank 数，未分配负载的 rank 也要占一项。
local targets = {}
for rank in pairs(mds) do
  -- 零表示本策略未向该 rank 分配导出量。
  targets[rank] = 0
end

-- 先补齐各 rank 的 load，后续判断和分配才能使用同一组数值。
mds_load()
-- 只有本地有负载且后继足够空闲时才改写后继这一项。
if when() then
  where(targets)
end

-- Mantle 按整数 rank 和数值目标量读取结果，try_rebalance 还会跳过低于 MIN_OFFLOAD 的目标。
return targets
