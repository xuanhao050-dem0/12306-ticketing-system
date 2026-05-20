package org.opengoofy.index12306.biz.orderservice;

import io.lettuce.core.RedisClient;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 订单延时关闭 + 幂等保护 模拟测试
 * <p>
 * 可以直接在 IDE 中运行，不需要启动 Spring 容器。
 * 前置条件：本地 Redis 已启动（localhost:6379）
 * <p>
 * 使用方式：右键 Run 或在关键行打断点 Debug 单步执行
 */
public class IdempotentSimulationTest {

    private static final String REDIS_URL = "redis://localhost:6379";

    // 与项目中 set_if_absent_and_get.lua 完全一致的 Lua 脚本
    private static final String LUA_SET_IF_ABSENT_AND_GET =
            "local key = KEYS[1]\n" +
            "local value = ARGV[1]\n" +
            "local expire_time_ms = ARGV[2]\n" +
            "return redis.call('SET', key, value, 'NX', 'GET', 'PX', expire_time_ms)";

    // 令牌桶回滚 Lua 脚本
    private static final String LUA_ROLLBACK_TOKEN =
            "local jsonArrayStr = ARGV[1]\n" +
            "local jsonArray = cjson.decode(jsonArrayStr)\n" +
            "for index, jsonObj in ipairs(jsonArray) do\n" +
            "    local seatType = tostring(jsonObj.seatType)\n" +
            "    local count = tonumber(jsonObj.count)\n" +
            "    redis.call('hincrby', KEYS[1], seatType, count)\n" +
            "end\n" +
            "return 0";

    // 消费状态枚举，对应项目中 IdempotentMQConsumeStatusEnum
    private static final String CONSUMING = "0";
    private static final String CONSUMED = "1";

    private static RedisCommands<String, String> syncCommands;
    private static StatefulRedisConnection<String, String> connection;

    public static void main(String[] args) throws Exception {
        RedisClient redisClient = RedisClient.create(REDIS_URL);
        connection = redisClient.connect();
        syncCommands = connection.sync();

        try {
            System.out.println("╔══════════════════════════════════════════════════════════╗");
            System.out.println("║    12306 订单延时关闭 + 幂等保护 模拟测试                 ║");
            System.out.println("╚══════════════════════════════════════════════════════════╝");
            System.out.println();

            cleanup();

            // ★ 在以下每个方法内打断点，可以单步观察状态变化
            scene1_normalFlow();
            scene2_duplicateConsumption();
            scene3_alreadyPaid();
            scene4_consumeFailThenRetry();
            scene5_concurrentConsumption();
            scene6_noIdempotentComparison();

        } finally {
            cleanup();
            connection.close();
            redisClient.shutdown();
        }
    }

    // ═══════════════════════════════════════════════════════
    //  场景 1：正常流程
    // ═══════════════════════════════════════════════════════
    static void scene1_normalFlow() {
        System.out.println("[场景 1] 正常流程：订单超时未支付，延时消息触发关闭");
        System.out.println("模拟：用户下单后 10 分钟内未支付，RocketMQ 延时消息投递");
        System.out.println();

        // 初始化资源
        String trainId = "train_001";
        syncCommands.hset("token_bucket:" + trainId, "1", "100");
        syncCommands.hset("remaining_ticket:" + trainId + "_BJ_SH", "1", "100");
        System.out.println("[初始化] 令牌桶 二等座=100, 余票缓存 二等座=100");
        System.out.println();

        String orderSn = "ORDER_NORMAL_001";
        String idempotentKey = "sim:delay_close_order:" + orderSn;

        // ★ 断点 1：进入消费方法，幂等检查之前
        System.out.println("[Step 1] RocketMQ 投递延时消息，消费者收到");
        IdempotentCheckResult checkResult = idempotentCheck(idempotentKey);
        // ★ 断点 2：观察 checkResult，应该是 FIRST_TIME
        System.out.println("  幂等检查结果: " + checkResult);

        if (checkResult == IdempotentCheckResult.CONSUMED_ALREADY) {
            System.out.println("  已消费过，静默返回");
            return;
        }
        if (checkResult == IdempotentCheckResult.PROCESSING) {
            System.out.println("  正在处理中，抛异常让 RocketMQ 重试");
            return;
        }

        // ★ 断点 3：执行业务逻辑
        System.out.println("[Step 2] 调用 order-service.closeTickOrder() → 订单状态改为 CLOSED");
        System.out.println("[Step 3] seatService.unlock() → 座位 LOCKED → AVAILABLE");

        syncCommands.hincrby("remaining_ticket:" + trainId + "_BJ_SH", "1", 1);
        String remain = syncCommands.hget("remaining_ticket:" + trainId + "_BJ_SH", "1");
        // ★ 断点 4：观察余票变化
        System.out.println("[Step 4] 回滚余票缓存 → 二等座余票=" + remain);

        syncCommands.eval(LUA_ROLLBACK_TOKEN, ScriptOutputType.INTEGER,
                new String[]{"token_bucket:" + trainId}, "[{\"seatType\":\"1\",\"count\":1}]");
        String token = syncCommands.hget("token_bucket:" + trainId, "1");
        // ★ 断点 5：观察令牌变化
        System.out.println("[Step 5] 回滚令牌桶 → 二等座令牌=" + token);

        // ★ 断点 6：标记消费完成
        markConsumed(idempotentKey);
        System.out.println("[Step 6] 标记幂等 Key → CONSUMED, TTL=7200s");
        System.out.println(">>> 消费成功");
        System.out.println();
    }

    // ═══════════════════════════════════════════════════════
    //  场景 2：重复消费
    // ═══════════════════════════════════════════════════════
    static void scene2_duplicateConsumption() {
        System.out.println("[场景 2] 重复消费：同一条消息被投递两次");
        System.out.println("模拟：RocketMQ 网络抖动导致消息重投");
        System.out.println();

        String orderSn = "ORDER_DUP_001";
        String idempotentKey = "sim:delay_close_order:" + orderSn;
        String trainId = "train_001";

        // 第 1 次消费
        System.out.println("[Step 1] 第 1 次消费（正常）：");
        IdempotentCheckResult r1 = idempotentCheck(idempotentKey);
        // ★ 断点：r1 应该是 FIRST_TIME
        System.out.println("  幂等检查: " + r1 + " → 首次消费，执行业务");
        syncCommands.hincrby("remaining_ticket:" + trainId + "_BJ_SH", "1", 1);
        markConsumed(idempotentKey);
        String remainAfter1st = syncCommands.hget("remaining_ticket:" + trainId + "_BJ_SH", "1");
        System.out.println("  余票=" + remainAfter1st + ", 幂等Key=CONSUMED");
        System.out.println();

        // 第 2 次消费（重复投递）
        System.out.println("[Step 2] 第 2 次消费（重复投递）：");
        IdempotentCheckResult r2 = idempotentCheck(idempotentKey);
        // ★ 断点：r2 应该是 CONSUMED_ALREADY，不会执行业务逻辑
        System.out.println("  幂等检查: " + r2 + " → 直接返回，不执行回滚");

        String remainAfter2nd = syncCommands.hget("remaining_ticket:" + trainId + "_BJ_SH", "1");
        System.out.println("  余票=" + remainAfter2nd + "（与第1次相同，没有被重复回滚）");

        if (remainAfter1st.equals(remainAfter2nd)) {
            System.out.println(">>> 幂等保护成功！余票没有被多回滚");
        } else {
            System.out.println(">>> 幂等保护失败！余票被重复回滚了");
        }
        System.out.println();
    }

    // ═══════════════════════════════════════════════════════
    //  场景 3：用户已支付
    // ═══════════════════════════════════════════════════════
    static void scene3_alreadyPaid() {
        System.out.println("[场景 3] 用户已支付：延时消息到达时订单已被支付");
        System.out.println();

        String orderSn = "ORDER_PAID_001";
        String idempotentKey = "sim:delay_close_order:" + orderSn;

        IdempotentCheckResult checkResult = idempotentCheck(idempotentKey);
        System.out.println("  幂等检查: " + checkResult + " → 首次消费");

        // ★ 断点：模拟 closeTickOrder 返回 false（已支付）
        boolean orderClosed = false; // 模拟：订单已支付，关闭失败
        System.out.println("  closeTickOrder() 返回: " + orderClosed);
        // ★ 断点：观察这里会跳过所有回滚
        if (!orderClosed) {
            System.out.println("  用户已支付订单，跳过座位/余票/令牌桶回滚");
        }

        markConsumed(idempotentKey);
        System.out.println("  标记 CONSUMED");
        System.out.println(">>> 已支付订单的资源完全没有被回滚，正确！");
        System.out.println();
    }

    // ═══════════════════════════════════════════════════════
    //  场景 4：消费失败后重试
    // ═══════════════════════════════════════════════════════
    static void scene4_consumeFailThenRetry() {
        System.out.println("[场景 4] 消费异常后重试：第一次消费失败，第二次成功");
        System.out.println();

        String orderSn = "ORDER_RETRY_001";
        String idempotentKey = "sim:delay_close_order:" + orderSn;
        String trainId = "train_001";

        // 第 1 次消费：失败
        System.out.println("[Step 1] 第 1 次消费，远程调用失败：");
        IdempotentCheckResult r1 = idempotentCheck(idempotentKey);
        System.out.println("  幂等检查: " + r1);
        // ★ 断点：模拟业务异常
        System.out.println("  closeTickOrder() 抛出异常！");
        exceptionProcessing(idempotentKey);
        System.out.println("  异常处理：删除幂等 Key，允许下次重试");
        System.out.println();

        // 第 2 次消费：成功
        System.out.println("[Step 2] RocketMQ 重试投递，第 2 次消费：");
        IdempotentCheckResult r2 = idempotentCheck(idempotentKey);
        // ★ 断点：r2 应该是 FIRST_TIME（因为上次异常时 Key 被删了）
        System.out.println("  幂等检查: " + r2 + " → Key 已被清除，可以重新消费");
        syncCommands.hincrby("remaining_ticket:" + trainId + "_BJ_SH", "1", 1);
        markConsumed(idempotentKey);
        System.out.println("  回滚成功，标记 CONSUMED");
        System.out.println(">>> 重试机制正常工作");
        System.out.println();
    }

    // ═══════════════════════════════════════════════════════
    //  场景 5：并发消费
    // ═══════════════════════════════════════════════════════
    static void scene5_concurrentConsumption() throws Exception {
        System.out.println("[场景 5] 并发模拟：10 个线程同时消费同一条消息");
        System.out.println();

        String orderSn = "ORDER_CONCURRENT_001";
        String idempotentKey = "sim:delay_close_order:" + orderSn;
        String trainId = "train_001";

        syncCommands.hset("token_bucket:" + trainId, "2", "50");
        syncCommands.hset("remaining_ticket:" + trainId + "_BJ_SH", "2", "50");

        int threadCount = 10;
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(threadCount);
        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger skipCount = new AtomicInteger(0);

        ExecutorService pool = Executors.newFixedThreadPool(threadCount);

        for (int i = 0; i < threadCount; i++) {
            final int threadId = i + 1;
            pool.submit(() -> {
                try {
                    startLatch.await(); // 所有线程同时开始

                    // ★ 断点：在这里打断点，观察并发时的 Redis 状态
                    IdempotentCheckResult result = idempotentCheck(idempotentKey);

                    if (result == IdempotentCheckResult.FIRST_TIME) {
                        // 首次消费
                        syncCommands.hincrby("remaining_ticket:" + trainId + "_BJ_SH", "2", 1);
                        syncCommands.eval(LUA_ROLLBACK_TOKEN, ScriptOutputType.INTEGER,
                                new String[]{"token_bucket:" + trainId}, "[{\"seatType\":\"2\",\"count\":1}]");
                        markConsumed(idempotentKey);
                        successCount.incrementAndGet();
                        System.out.printf("  线程 %02d: 首次消费成功 → 余票+1, 令牌+1%n", threadId);
                    } else {
                        skipCount.incrementAndGet();
                        System.out.printf("  线程 %02d: %s → 被拦截%n", threadId, result);
                    }
                } catch (Exception e) {
                    System.out.printf("  线程 %02d: 异常 %s%n", threadId, e.getMessage());
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        startLatch.countDown(); // 触发所有线程同时执行
        doneLatch.await();
        pool.shutdown();

        String remain = syncCommands.hget("remaining_ticket:" + trainId + "_BJ_SH", "2");
        String token = syncCommands.hget("token_bucket:" + trainId, "2");

        System.out.println();
        System.out.println("  成功消费: " + successCount.get() + " 次");
        System.out.println("  被拦截:   " + skipCount.get() + " 次");
        System.out.println("  余票=" + remain + ", 令牌=" + token);

        if ("51".equals(remain) && "51".equals(token)) {
            System.out.println(">>> 幂等保护成功！10 个并发只有 1 个真正执行了回滚");
        } else {
            System.out.println(">>> 幂等保护失败！余票或令牌被多次回滚");
        }
        System.out.println();
    }

    // ═══════════════════════════════════════════════════════
    //  场景 6：无幂等保护对比
    // ═══════════════════════════════════════════════════════
    static void scene6_noIdempotentComparison() {
        System.out.println("[场景 6] 无幂等保护的对比：如果不用幂等会怎样？");
        System.out.println();

        String trainId = "train_NAIVE";
        syncCommands.hset("remaining_ticket:" + trainId, "1", "100");
        syncCommands.hset("token_bucket:" + trainId, "1", "100");
        System.out.println("[初始] 余票=100, 令牌=100");
        System.out.println();

        System.out.println("模拟 5 次重复消费（无幂等保护）：");
        for (int i = 1; i <= 5; i++) {
            // 直接回滚，不做任何幂等检查
            syncCommands.hincrby("remaining_ticket:" + trainId, "1", 1);
            syncCommands.eval(LUA_ROLLBACK_TOKEN, ScriptOutputType.INTEGER,
                    new String[]{"token_bucket:" + trainId}, "[{\"seatType\":\"1\",\"count\":1}]");
            String remain = syncCommands.hget("remaining_ticket:" + trainId, "1");
            String token = syncCommands.hget("token_bucket:" + trainId, "1");
            // ★ 断点：观察每次回滚后余票都在虚增
            System.out.printf("  第 %d 次回滚 → 余票=%s, 令牌=%s%n", i, remain, token);
        }

        System.out.println();
        System.out.println(">>> 问题暴露：100 张票变成了 105！余票虚增会导致超卖！");
        System.out.println();
    }

    // ═══════════════════════════════════════════════════════
    //  幂等机制实现（与项目中 IdempotentSpELByMQExecuteHandler 逻辑一致）
    // ═══════════════════════════════════════════════════════

    enum IdempotentCheckResult {
        FIRST_TIME,         // 首次消费，Key 不存在
        PROCESSING,         // 正在处理中（CONSUMING）
        CONSUMED_ALREADY    // 已完成（CONSUMED）
    }

    /**
     * 幂等检查 — 对应 IdempotentSpELByMQExecuteHandler.handler()
     * 使用 Lua 脚本原子性地 SET IF ABSENT + GET
     */
    static IdempotentCheckResult idempotentCheck(String key) {
        // ★ 断点建议：在这里观察 key 和返回值
        String result = syncCommands.eval(
                LUA_SET_IF_ABSENT_AND_GET,
                ScriptOutputType.VALUE,
                new String[]{key},
                CONSUMING,    // value = "0" (CONSUMING)
                "600000"      // 600 秒 TTL（10 分钟，与消息延时对应）
        );

        if (result == null || "nil".equals(result)) {
            // Key 不存在 → 首次消费，Lua 已经写入 CONSUMING
            return IdempotentCheckResult.FIRST_TIME;
        } else if (CONSUMING.equals(result)) {
            // Key 存在且值为 CONSUMING → 正在处理中
            return IdempotentCheckResult.PROCESSING;
        } else {
            // Key 存在且值为 CONSUMED → 已完成
            return IdempotentCheckResult.CONSUMED_ALREADY;
        }
    }

    /**
     * 标记消费完成 — 对应 IdempotentSpELByMQExecuteHandler.postProcessing()
     */
    static void markConsumed(String key) {
        // ★ 断点建议：观察 key 从 CONSUMING 变为 CONSUMED
        syncCommands.setex(key, 7200, CONSUMED); // TTL=7200s(2h)
    }

    /**
     * 异常处理 — 对应 IdempotentSpELByMQExecuteHandler.exceptionProcessing()
     */
    static void exceptionProcessing(String key) {
        // ★ 断点建议：观察 key 被删除
        syncCommands.del(key);
    }

    // ═══════════════════════════════════════════════════════
    //  辅助方法
    // ═══════════════════════════════════════════════════════

    static void cleanup() {
        List<String> keys = Arrays.asList(
                "sim:delay_close_order:ORDER_NORMAL_001",
                "sim:delay_close_order:ORDER_DUP_001",
                "sim:delay_close_order:ORDER_PAID_001",
                "sim:delay_close_order:ORDER_RETRY_001",
                "sim:delay_close_order:ORDER_CONCURRENT_001",
                "token_bucket:train_001",
                "token_bucket:train_NAIVE",
                "remaining_ticket:train_001_BJ_SH",
                "remaining_ticket:train_NAIVE"
        );
        for (String key : keys) {
            syncCommands.del(key);
        }
    }
}
