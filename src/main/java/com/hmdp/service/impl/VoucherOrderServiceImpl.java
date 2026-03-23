package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.entity.VoucherOrderOutbox;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.mapper.VoucherOrderOutboxMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.aop.framework.AopContext;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.stream.*;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.PostConstruct;
import javax.annotation.Resource;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;

/**
 * <p>
 * 服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Slf4j
@Service
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {

    @Resource
    private ISeckillVoucherService seckillVoucherService;

    @Resource
    private RedisIdWorker redisIdWorker;
    @Autowired
    private StringRedisTemplate stringRedisTemplate;

    @Resource
    private RedissonClient redissonClient;

    @Resource
    private IVoucherOrderService voucherOrderService;

    @Resource
    private VoucherOrderOutboxMapper outboxMapper;

    private static final DefaultRedisScript<Long> SECKILL_SCRIPT;

    static {
        SECKILL_SCRIPT = new DefaultRedisScript<>();
        SECKILL_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));
        SECKILL_SCRIPT.setResultType(Long.class);
    }

    /**
     * 秒杀下单线程池：
     * 1. 核心线程数(corePoolSize)：设置为 16，针对数据库写入这种 I/O 密集型任务，通常设置为 CPU 核数的 2 倍。
     * 2. 最大线程数(maximumPoolSize)：设置为 32，在极端高峰期允许增加线程以快速消耗 Redis Stream 中的积压消息。
     * 3. 阻塞队列(workQueue)：使用 ArrayBlockingQueue 并限制容量为 10000，平衡内存占用与吞吐量，防止 OOM。
     * 4. 拒绝策略(handler)：使用 CallerRunsPolicy，确保在系统达到极限时，下单任务不被丢弃，而是回退到主线程执行，保障业务完整性。
     */
    private static final ExecutorService SECKILL_ORDER_EXECUTOR = new ThreadPoolExecutor(
            16,
            32,
            60L,
            TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(10000),
            new ThreadFactory() {
                private final java.util.concurrent.atomic.AtomicInteger count = new java.util.concurrent.atomic.AtomicInteger(1);
                @Override
                public Thread newThread(Runnable r) {
                    return new Thread(r, "seckill-handler-" + count.getAndIncrement());
                }
            },
            new ThreadPoolExecutor.CallerRunsPolicy()
    );

    // 本地消息表自愈调度器
    private final ScheduledExecutorService OUTBOX_RECOVERY_EXECUTOR = Executors.newSingleThreadScheduledExecutor(
            r -> new Thread(r, "outbox-recovery-task")
    );

    @PostConstruct
    private void init() {
        // 1. 初始化消息队列消费组 (自愈逻辑)
        // ... (保持原逻辑)
        try {
            stringRedisTemplate.opsForStream().createGroup("stream.orders", ReadOffset.from("0"), "order-group");
            log.info("成功创建 Redis Stream 消费组 order-group");
        } catch (Exception e) {
            log.info("消费组 order-group 已存在，无需重复创建");
        }

        // 2. 开启 16 个并发消费者
        for (int i = 1; i <= 16; i++) {
            String consumerName = "c" + i;
            SECKILL_ORDER_EXECUTOR.submit(new VoucherOrderHandler(consumerName));
        }

        // 3. 启动 Outbox 消息表扫描任务
        OUTBOX_RECOVERY_EXECUTOR.scheduleAtFixedRate(this::recoverOutboxMessages, 1, 1, TimeUnit.MINUTES);

        // 4. 启动线程池动态监控任务 (简历核心亮点：可观测性设计)
        OUTBOX_RECOVERY_EXECUTOR.scheduleAtFixedRate(() -> {
            ThreadPoolExecutor executor = (ThreadPoolExecutor) SECKILL_ORDER_EXECUTOR;
            log.info("===> [线程池监控] 活跃线程: {}, 队列任务: {}, 完成总数: {}, 核心线程: {}",
                    executor.getActiveCount(),
                    executor.getQueue().size(),
                    executor.getCompletedTaskCount(),
                    executor.getCorePoolSize());
        }, 10, 10, TimeUnit.SECONDS);
    }

    /**
     * Outbox 消息补偿逻辑：
     * 扫描 tb_voucher_order_outbox 中状态为 0 (PENDING) 且创建时间超过 1 分钟的记录。
     * 这类记录通常意味着 Lua 脚本执行成功但 Redis Stream 消息丢失，或者后续异步下单事务失败。
     */
    private void recoverOutboxMessages() {
        try {
            // 1. 查询超过 1 分钟仍处于 PENDING 状态的消息
            java.time.LocalDateTime oneMinuteAgo = java.time.LocalDateTime.now().minusMinutes(1);
            List<VoucherOrderOutbox> pendingMessages = outboxMapper.selectList(
                    new com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper<VoucherOrderOutbox>()
                            .eq(VoucherOrderOutbox::getStatus, 0)
                            .le(VoucherOrderOutbox::getCreateTime, oneMinuteAgo)
                            .last("LIMIT 100")
            );

            if (pendingMessages == null || pendingMessages.isEmpty()) {
                return;
            }

            for (VoucherOrderOutbox message : pendingMessages) {
                log.info("发现待补偿消息，订单ID: {}", message.getOrderId());
                // 2. 校验数据库是否已有对应订单 (防止重复下单，虽然 createVoucherOrder 有幂等校验)
                int count = query().eq("id", message.getOrderId()).count();
                if (count > 0) {
                    // 订单已入库，说明只是没来得及更新 Outbox 状态
                    outboxMapper.update(null, new com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper<VoucherOrderOutbox>()
                            .setEntityClass(VoucherOrderOutbox.class)
                            .eq(VoucherOrderOutbox::getId, message.getId())
                            .set(VoucherOrderOutbox::getStatus, 1));
                    continue;
                }

                // 3. 订单未入库，尝试重新向 Redis Stream 投递消息
                VoucherOrder order = cn.hutool.json.JSONUtil.toBean(message.getPayload(), VoucherOrder.class);
                try {
                    Map<String, Object> map = BeanUtil.beanToMap(order);
                    stringRedisTemplate.opsForStream().add("stream.orders", map);
                    
                    // 4. 更新重试次数
                    outboxMapper.update(null, new com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper<VoucherOrderOutbox>()
                            .setEntityClass(VoucherOrderOutbox.class)
                            .eq(VoucherOrderOutbox::getId, message.getId())
                            .setSql("retry_count = retry_count + 1"));
                } catch (Exception e) {
                    log.error("补偿消息重投失败，订单ID: {}", message.getOrderId(), e);
                }
            }
        } catch (Exception e) {
            log.error("Outbox 补偿任务执行异常", e);
        }
    }

    private class VoucherOrderHandler implements Runnable {
        private final String queueName = "stream.orders";
        private final String consumerName;

        public VoucherOrderHandler(String consumerName) {
            this.consumerName = consumerName;
        }

        @Override
        public void run() {
            while (true) {
                try {
                    // 1.获取消息队列中的订单信息：批量读取 50 条以提升性能
                    List<MapRecord<String, Object, Object>> list = stringRedisTemplate.opsForStream().read(
                            Consumer.from("order-group", consumerName),
                            StreamReadOptions.empty().count(50).block(Duration.ofSeconds(2)),
                            StreamOffset.create(queueName, ReadOffset.lastConsumed())
                    );
                    // 2.判断消息获取是否成功
                    if (list == null || list.isEmpty()) {
                        continue;
                    }
                    // 3. 循环处理消息
                    for (MapRecord<String, Object, Object> record : list) {
                        try {
                            Map<Object, Object> values = record.getValue();
                            VoucherOrder voucherOrder = BeanUtil.fillBeanWithMap(values, new VoucherOrder(), true);
                            // 直接调用事务方法下单，不再使用冗余的分布式锁
                            voucherOrderService.createVoucherOrder(voucherOrder);
                            // ACK确认
                            stringRedisTemplate.opsForStream().acknowledge(queueName, "order-group", record.getId());
                        } catch (Exception e) {
                            log.error("单条消息处理异常：", e);
                        }
                    }
                } catch (Exception e) {
                    log.error("订单处理异常（消费者：{}）：", consumerName, e);
                    handlePendingList();
                }
            }
        }

        private void handlePendingList() {
            while (true) {
                try {
                    // 1.获取pending-list中的订单信息
                    List<MapRecord<String, Object, Object>> list = stringRedisTemplate.opsForStream().read(
                            Consumer.from("order-group", consumerName),
                            StreamReadOptions.empty().count(50),
                            StreamOffset.create(queueName, ReadOffset.from("0"))
                    );
                    // 2.判断消息获取是否成功
                    if (list == null || list.isEmpty()) {
                        break;
                    }
                    // 3. 循环处理
                    for (MapRecord<String, Object, Object> record : list) {
                        try {
                            Map<Object, Object> values = record.getValue();
                            VoucherOrder voucherOrder = BeanUtil.fillBeanWithMap(values, new VoucherOrder(), true);
                            voucherOrderService.createVoucherOrder(voucherOrder);
                            // ACK确认
                            stringRedisTemplate.opsForStream().acknowledge(queueName, "order-group", record.getId());
                        } catch (Exception e) {
                            log.error("Pending-list单条处理异常：", e);
                        }
                    }
                } catch (Exception e) {
                    log.error("处理pending-list异常（消费者：{}）：", consumerName, e);
                    try {
                        Thread.sleep(50);
                    } catch (InterruptedException ex) {
                        ex.printStackTrace();
                    }
                }
            }
        }
    }

    private void handleVoucherOrder(VoucherOrder voucherOrder) {
        // 此处不再需要单独的方法，逻辑已内联至 run 循环中
    }

    @Override
    public Result seckillVoucher(Long voucherId) {
        // 获取用户
        Long userId = UserHolder.getUser().getId();
        // 获取订单id
        long orderId = redisIdWorker.nextId("order");
        // 1. 执行lua脚本
        Long result = stringRedisTemplate.execute(
                SECKILL_SCRIPT,
                Collections.emptyList(),
                voucherId.toString(), userId.toString(), String.valueOf(orderId)
        );
        // 2. 判断是否为0
        int r = result.intValue();
        if (r != 0) {
            return Result.fail(r == 1 ? "库存不足" : "不能重复下单");
        }
        
        // 2.1 插入本地消息表 (PENDING状态)，用于后续自愈
        VoucherOrderOutbox outbox = new VoucherOrderOutbox();
        outbox.setId(redisIdWorker.nextId("outbox"));
        outbox.setOrderId(orderId);
        VoucherOrder vo = new VoucherOrder();
        vo.setId(orderId); vo.setUserId(userId); vo.setVoucherId(voucherId);
        outbox.setPayload(cn.hutool.json.JSONUtil.toJsonStr(vo));
        outbox.setStatus(0); // 待处理
        outbox.setRetryCount(0);
        outboxMapper.insert(outbox);

        // 3. 直接返回订单ID，无需再操作成员变量 proxy
        return Result.ok(orderId);
    }

//    private IVoucherOrderService proxy;
//    @Override
//    public synchronized Result seckillVoucher(Long voucherId) {
//        // 获取用户
//        Long userId = UserHolder.getUser().getId();
//        // 1. 执行lua脚本
//        Long result = stringRedisTemplate.execute(
//                SECKILL_SCRIPT,
//                Collections.emptyList(),
//                voucherId.toString(),userId.toString()
//        );
//        // 2. 判断是否为0
//        int r = result.intValue();
//        if (r != 0) {
//            return Result.fail(r == 1 ? "库存不足" : "不能重复下单");
//        }
//        // 2.1 不为0， 代表没有购买资格
//        VoucherOrder voucherOrder = new VoucherOrder();
//        // 2.2 如果为0，有购买资格，放入阻塞队列
//        long orderId = redisIdWorker.nextId("order");
//        voucherOrder.setId(orderId);
//        voucherOrder.setUserId(userId);
//        voucherOrder.setVoucherId(voucherId);
//        orderTasks.add(voucherOrder);
//
//        // 获取代理对象（事务）
//        proxy = (IVoucherOrderService) AopContext.currentProxy();
//
//        // 3.0 返回
//        return Result.ok(orderId);
//    }

//    @Override
//    public synchronized Result seckillVoucher(Long voucherId) {
//        // 1. 查询优惠劵
//        SeckillVoucher voucher = seckillVoucherService.getById(voucherId);
//        // 2. 判断秒杀是否开始
//        if (voucher.getBeginTime().isAfter(LocalDateTime.now())) {
//            return Result.fail("秒杀尚未开始");
//        }
//        // 3. 判断秒杀是否结束
//        if (voucher.getEndTime().isBefore(LocalDateTime.now())) {
//            return Result.fail("秒杀已经结束！");
//        }
//        // 4. 判断库存是否重组
//        if (voucher.getStock() < 1) {
//            return Result.fail("库存不足！");
//        }
//
//        Long userId = UserHolder.getUser().getId();

    /// /        SimpleRedisLock lock = new SimpleRedisLock("order" + userId, stringRedisTemplate);
//        RLock lock = redissonClient.getLock("lock:order:" + userId);
//
//        boolean isLock = lock.tryLock();
//        if (!isLock) {
//            // 获取锁失败，返回错误或者重试
//            return Result.fail("不允许重复下单");
//        }
//
//        try {
//            // 获取事务代理对象
//            IVoucherOrderService proxy = (IVoucherOrderService) AopContext.currentProxy();
//            return proxy.createVoucherOrder(voucherId);
//        } finally {
//            // 释放锁
//            lock.unlock();
//        }
//
//    }
    @Transactional
    public void createVoucherOrder(VoucherOrder voucherOrder) {
        // 5. 一人一单
        Long userId = voucherOrder.getUserId();
        Long voucherId = voucherOrder.getVoucherId();
        // 5.1 查询订单
        int count = query().eq("user_id", userId).eq("voucher_id", voucherId).count();
        // 5.2 判断是否存在
        if (count > 0) {
            log.error("用户已购买一次");
            return;
        }

        // 5. 扣减库存
        boolean success = seckillVoucherService.update()
                .setSql("stock = stock - 1")
                .eq("voucher_id", voucherId).gt("stock", 0)
                .update();

        if (!success) {
            // 失败
            log.error("库存不足");
            return;
        }

        // 7. 保存订单
        save(voucherOrder);

        // 8. 落地 Outbox 模式：更新本地消息表状态为 SUCCESS (1) (简历核心亮点)
        // 这一步在异步下单的事务内执行。如果事务提交成功，说明 DB 订单和“已处理”状态同步达成
        outboxMapper.update(null, new com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper<com.hmdp.entity.VoucherOrderOutbox>()
                .setEntityClass(com.hmdp.entity.VoucherOrderOutbox.class)
                .eq(com.hmdp.entity.VoucherOrderOutbox::getOrderId, voucherOrder.getId())
                .set(com.hmdp.entity.VoucherOrderOutbox::getStatus, 1));
    }
}
