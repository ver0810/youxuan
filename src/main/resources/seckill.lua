-- 1. 参数列表
local voucherId = ARGV[1]
local userId = ARGV[2]
local orderId = ARGV[3]

-- 2. 数据key
local stockKey = 'seckill:stock:' .. voucherId
local orderKey = 'seckill:order:' .. voucherId

-- 3. 脚本业务
-- 3.1 获取库存信息
local stock = redis.call('get', stockKey)

-- 3.2 判空校验（核心修复：防止 tonumber(nil) 导致的崩溃）
if (not stock or stock == '') then
    return 1  -- 视为库存不足
end

-- 3.3 判断库存是否充足
if (tonumber(stock) <= 0) then
    return 1
end

-- 3.4 判断用户是否重复下单
if (redis.call('sismember', orderKey, userId) == 1) then
    return 2
end

-- 3.5 扣库存
redis.call('incrby', stockKey, -1)
-- 3.6 记录已下单用户
redis.call('sadd', orderKey, userId)
-- 3.7 发送消息到队列中 XADD stream.orders * k1 v1 k2 v2
redis.call('xadd', 'stream.orders', '*', 'userId', userId, 'voucherId', voucherId, 'id', orderId)
return 0