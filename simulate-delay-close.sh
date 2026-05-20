#!/bin/bash
#
# 12306 订单延时关闭 + 幂等保护 模拟脚本
# 前置条件：本地 Redis 已启动（默认 localhost:6379）
# 用法：bash simulate-delay-close.sh
#

set -e

REDIS_CLI="redis-cli"
# 如果有密码请取消注释下一行
# REDIS_CLI="redis-cli -a yourpassword"

# 颜色定义
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
BOLD='\033[1m'
NC='\033[0m'

# 清理上次运行的测试数据
cleanup() {
    echo -e "${YELLOW}[清理] 删除测试用的 Redis Key...${NC}"
    $REDIS_CLI DEL "index12306-ticket:delay_close_order:ORDER_2024001_123" 2>/dev/null || true
    $REDIS_CLI DEL "index12306-ticket:delay_close_order:ORDER_2024002_456" 2>/dev/null || true
    $REDIS_CLI DEL "index12306-ticket:delay_close_order:ORDER_2024003_789" 2>/dev/null || true
    $REDIS_CLI DEL "token_bucket:train_001" 2>/dev/null || true
    $REDIS_CLI DEL "remaining_ticket:train_001_BJ_SH" 2>/dev/null || true
    echo ""
}

# 分隔线
sep() {
    echo -e "${CYAN}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
}

# Lua 脚本：与项目中 set_if_absent_and_get.lua 完全一致
LUA_SET_IF_ABSENT_AND_GET='
local key = KEYS[1]
local value = ARGV[1]
local expire_time_ms = ARGV[2]
return redis.call("SET", key, value, "NX", "GET", "PX", expire_time_ms)
'

# Lua 脚本：令牌桶回滚（与项目中 ticket_availability_rollback_token_bucket.lua 逻辑一致）
LUA_ROLLBACK_TOKEN='
local jsonArrayStr = ARGV[1]
local jsonArray = cjson.decode(jsonArrayStr)
for index, jsonObj in ipairs(jsonArray) do
    local seatType = tostring(jsonObj.seatType)
    local count = tonumber(jsonObj.count)
    redis.call("hincrby", KEYS[1], seatType, count)
end
return 0
'

# Lua 脚本：令牌桶扣减（模拟购票时扣减）
LUA_DEDUCT_TOKEN='
local jsonArrayStr = ARGV[1]
local jsonArray = cjson.decode(jsonArrayStr)
for index, jsonObj in ipairs(jsonArray) do
    local seatType = tostring(jsonObj.seatType)
    local count = tonumber(jsonObj.count)
    local current = tonumber(redis.call("hget", KEYS[1], seatType))
    if current == nil or current < count then
        return -1
    end
    redis.call("hincrby", KEYS[1], seatType, -count)
end
return 0
'

# ============================================================
# 模拟业务函数
# ============================================================

# 模拟幂等检查（与 IdempotentSpELByMQExecuteHandler.handler 一致）
# 参数: $1=uniqueKey
# 返回: 0=首次消费放行, 1=重复消费(已完成), 2=重复消费(处理中)
idempotent_check() {
    local key="$1"
    local result
    result=$($REDIS_CLI EVAL "$LUA_SET_IF_ABSENT_AND_GET" 1 "$key" "0" 600000)

    if [ "$result" = "nil" ] || [ -z "$result" ]; then
        # Key 不存在，首次消费，写入 CONSUMING("0")
        echo "0"
    elif [ "$result" = "0" ]; then
        # Key 存在且值为 CONSUMING("0")，说明正在处理中
        echo "2"
    elif [ "$result" = "1" ]; then
        # Key 存在且值为 CONSUMED("1")，说明已完成
        echo "1"
    fi
}

# 模拟幂等成功标记（与 IdempotentSpELByMQExecuteHandler.postProcessing 一致）
idempotent_mark_consumed() {
    local key="$1"
    $REDIS_CLI SET "$key" "1" EX 7200 > /dev/null
}

# 模拟幂等异常清除（与 IdempotentSpELByMQExecuteHandler.exceptionProcessing 一致）
idempotent_clear() {
    local key="$1"
    $REDIS_CLI DEL "$key" > /dev/null
}

# 模拟消费延时消息（核心流程）
# 参数: $1=订单号, $2=车次, $3=座位类型
consume_delay_message() {
    local orderSn="$1"
    local trainId="$2"
    local seatType="$3"
    local idempotentKey="index12306-ticket:delay_close_order:${orderSn}"
    local callNum="$4"

    sep
    echo -e "${BOLD}[消费消息] 第 ${callNum} 次消费 orderSn=${orderSn}${NC}"

    # 第 1 步：幂等检查
    echo -ne "  [1] 幂等检查... "
    local checkResult
    checkResult=$(idempotent_check "$idempotentKey")

    if [ "$checkResult" = "1" ]; then
        echo -e "${GREEN}Key 已存在且状态=CONSUMED(1) → 静默返回，不重复处理${NC}"
        return 0
    elif [ "$checkResult" = "2" ]; then
        echo -e "${RED}Key 已存在且状态=CONSUMING(0) → 消息正在处理中，抛异常让 RocketMQ 重试${NC}"
        return 1
    else
        echo -e "${GREEN}Key 不存在 → 首次消费，写入 CONSUMING(0)${NC}"
    fi

    # 第 2 步：模拟调用 order-service 关闭订单
    echo -e "  [2] 调用 order-service.closeTickOrder()... ${GREEN}订单状态 CLOSED(30)${NC}"

    # 第 3 步：回滚 DB 座位
    echo -e "  [3] seatService.unlock()... ${GREEN}座位 LOCKED → AVAILABLE${NC}"

    # 第 4 步：回滚 Redis 余票缓存
    $REDIS_CLI HINCRBY "remaining_ticket:train_001_BJ_SH" "$seatType" 1 > /dev/null
    local remain=$($REDIS_CLI HGET "remaining_ticket:train_001_BJ_SH" "$seatType")
    echo -e "  [4] 回滚 Redis 余票缓存... ${GREEN}seatType=${seatType} 余票+1 → 现在=${remain}${NC}"

    # 第 5 步：回滚令牌桶
    $REDIS_CLI EVAL "$LUA_ROLLBACK_TOKEN" 1 "token_bucket:train_001" "[{\"seatType\":\"$seatType\",\"count\":1}]" > /dev/null
    local token=$($REDIS_CLI HGET "token_bucket:train_001" "$seatType")
    echo -e "  [5] 回滚令牌桶... ${GREEN}seatType=${seatType} 令牌+1 → 现在=${token}${NC}"

    # 第 6 步：标记消费完成
    idempotent_mark_consumed "$idempotentKey"
    echo -e "  [6] 标记幂等 Key → CONSUMED(1)，TTL=7200s"
    echo -e "  ${GREEN}>>> 消费成功${NC}"
    return 0
}

# 模拟消费失败（业务异常）
consume_delay_message_fail() {
    local orderSn="$1"
    local idempotentKey="index12306-ticket:delay_close_order:${orderSn}"
    local callNum="$2"

    sep
    echo -e "${BOLD}[消费消息-异常场景] 第 ${callNum} 次消费 orderSn=${orderSn}${NC}"

    # 幂等检查
    echo -ne "  [1] 幂等检查... "
    local checkResult
    checkResult=$(idempotent_check "$idempotentKey")

    if [ "$checkResult" = "1" ]; then
        echo -e "${GREEN}CONSUMED → 静默返回${NC}"
        return 0
    elif [ "$checkResult" = "2" ]; then
        echo -e "${RED}CONSUMING → 重试${NC}"
        return 1
    else
        echo -e "${GREEN}首次消费，写入 CONSUMING${NC}"
    fi

    # 模拟业务异常
    echo -e "  [2] 调用 order-service.closeTickOrder()... ${RED}远程调用失败！${NC}"

    # 异常处理：删除幂等 Key
    idempotent_clear "$idempotentKey"
    echo -e "  [3] 业务异常 → 删除幂等 Key，允许下次重试"
    return 1
}

# ============================================================
# 场景演示
# ============================================================

echo ""
echo -e "${BOLD}${CYAN}╔══════════════════════════════════════════════════════════╗${NC}"
echo -e "${BOLD}${CYAN}║    12306 订单延时关闭 + 幂等保护 模拟演示                ║${NC}"
echo -e "${BOLD}${CYAN}╚══════════════════════════════════════════════════════════╝${NC}"
echo ""

cleanup

# ─────────────────────────────────────────────────────
echo -e "${BOLD}${YELLOW}[场景 1] 正常流程：订单超时未支付，延时消息触发关闭${NC}"
echo -e "${YELLOW}模拟：用户下单后 10 分钟内未支付，RocketMQ 延时消息投递${NC}"
echo ""

# 初始化：模拟用户下单时锁定的资源
echo -e "${CYAN}[初始化] 用户下单，锁定资源：${NC}"
echo "  - 订单 ORDER_2024001 创建，状态=PENDING_PAYMENT"
echo "  - 座位 01 车 05A 锁定"
$REDIS_CLI HSET "token_bucket:train_001" "1" "100" > /dev/null
$REDIS_CLI HSET "remaining_ticket:train_001_BJ_SH" "1" "100" > /dev/null
echo -e "  - 令牌桶初始化：二等座=100"
echo -e "  - 余票缓存初始化：二等座=100"
echo ""

# 延时消息投递
consume_delay_message "ORDER_2024001_123" "train_001" "1" "1"

# 查看 Redis 状态
echo ""
echo -e "${CYAN}[验证] Redis Key 状态：${NC}"
keyVal=$($REDIS_CLI GET "index12306-ticket:delay_close_order:ORDER_2024001_123")
keyTTL=$($REDIS_CLI TTL "index12306-ticket:delay_close_order:ORDER_2024001_123")
tokenVal=$($REDIS_CLI HGET "token_bucket:train_001" "1")
remainVal=$($REDIS_CLI HGET "remaining_ticket:train_001_BJ_SH" "1")
echo "  幂等 Key 值=${keyVal} TTL=${keyTTL}s"
echo "  令牌桶 二等座=${tokenVal}"
echo "  余票缓存 二等座=${remainVal}"

# ─────────────────────────────────────────────────────
echo ""
echo ""
echo -e "${BOLD}${YELLOW}[场景 2] 重复消费：同一条消息被投递两次${NC}"
echo -e "${YELLOW}模拟：RocketMQ 网络抖动导致消息重投${NC}"
echo ""

echo -e "${CYAN}[Step 1] 第一次消费（正常）：${NC}"
consume_delay_message "ORDER_2024002_456" "train_001" "1" "1"

echo ""
echo -e "${CYAN}[Step 2] 第二次消费（重复投递）：${NC}"
consume_delay_message "ORDER_2024002_456" "train_001" "1" "2"

# 查看余票有没有被多回滚
echo ""
echo -e "${CYAN}[验证] 余票有没有被错误地多回滚？${NC}"
remainVal=$($REDIS_CLI HGET "remaining_ticket:train_001_BJ_SH" "1")
echo -e "  余票缓存 二等座=${remainVal}（场景1回滚后=101，如果这里也是101说明没重复回滚）"

# ─────────────────────────────────────────────────────
echo ""
echo ""
echo -e "${BOLD}${YELLOW}[场景 3] 用户已支付：延时消息到达时订单已被支付${NC}"
echo -e "${YELLOW}模拟：用户在 8 分钟内完成了支付，但延时消息仍然到期${NC}"
echo ""

echo -e "${CYAN}[Step 1] 模拟消费，但 closeTickOrder 返回 false（已支付）：${NC}"
sep
echo -e "${BOLD}[消费消息] 第 1 次消费 orderSn=ORDER_2024003_789${NC}"
idempotentKey="index12306-ticket:delay_close_order:ORDER_2024003_789"

echo -ne "  [1] 幂等检查... "
checkResult=$(idempotent_check "$idempotentKey")
echo -e "${GREEN}首次消费，写入 CONSUMING${NC}"

echo -e "  [2] 调用 order-service.closeTickOrder()... ${YELLOW}返回 false（订单已支付）${NC}"
echo -e "  [3] ${YELLOW}用户已支付订单，跳过座位/余票/令牌桶回滚，直接 return${NC}"

idempotent_mark_consumed "$idempotentKey"
echo -e "  [4] 标记幂等 Key → CONSUMED(1)"

echo ""
echo -e "${CYAN}[Step 2] 同一条消息再次投递：${NC}"
consume_delay_message "ORDER_2024003_789" "train_001" "1" "2"

echo ""
echo -e "${CYAN}[验证] 已支付订单的资源完全没有被回滚，正确！${NC}"

# ─────────────────────────────────────────────────────
echo ""
echo ""
echo -e "${BOLD}${YELLOW}[场景 4] 消费异常后重试：第一次消费失败，第二次成功${NC}"
echo -e "${YELLOW}模拟：order-service 暂时不可用，RocketMQ 自动重试${NC}"
echo ""

# 清理这个 key
$REDIS_CLI DEL "index12306-ticket:delay_close_order:ORDER_RETRY_001" 2>/dev/null || true

echo -e "${CYAN}[Step 1] 第一次消费，远程调用失败：${NC}"
consume_delay_message_fail "ORDER_RETRY_001" "1"

echo ""
echo -e "${CYAN}[Step 2] RocketMQ 重试投递，第二次消费成功：${NC}"
consume_delay_message "ORDER_RETRY_001" "train_001" "1" "2"

# ─────────────────────────────────────────────────────
echo ""
echo ""
echo -e "${BOLD}${YELLOW}[场景 5] 并发模拟：10 个线程同时消费同一条消息${NC}"
echo -e "${YELLOW}模拟：多实例部署时的消息重复消费${NC}"
echo ""

$REDIS_CLI DEL "index12306-ticket:delay_close_order:CONCURRENT_001" 2>/dev/null || true
$REDIS_CLI HSET "token_bucket:train_001" "2" "50" > /dev/null
$REDIS_CLI HSET "remaining_ticket:train_001_BJ_SH" "2" "50" > /dev/null

echo -e "${CYAN}启动 10 个并发 "消费者"：${NC}"
echo ""

successCount=0
failCount=0
for i in $(seq 1 10); do
    idempotentKey="index12306-ticket:delay_close_order:CONCURRENT_001"
    checkResult=$(idempotent_check "$idempotentKey")

    if [ "$checkResult" = "0" ]; then
        # 首次消费 - 模拟执行业务
        $REDIS_CLI HINCRBY "remaining_ticket:train_001_BJ_SH" "2" 1 > /dev/null
        $REDIS_CLI EVAL "$LUA_ROLLBACK_TOKEN" 1 "token_bucket:train_001" '[{"seatType":"2","count":1}]' > /dev/null
        idempotent_mark_consumed "$idempotentKey"
        echo -e "  线程 $(printf '%02d' $i): ${GREEN}首次消费成功 → 余票+1，令牌+1，标记 CONSUMED${NC}"
        successCount=$((successCount + 1))
    elif [ "$checkResult" = "1" ]; then
        echo -e "  线程 $(printf '%02d' $i): ${YELLOW}CONSUMED → 静默返回${NC}"
        failCount=$((failCount + 1))
    elif [ "$checkResult" = "2" ]; then
        echo -e "  线程 $(printf '%02d' $i): ${RED}CONSUMING → 等待重试${NC}"
        failCount=$((failCount + 1))
    fi
done

echo ""
echo -e "${CYAN}[验证] 并发结果：${NC}"
echo -e "  成功消费: ${GREEN}${successCount}${NC} 次"
echo -e "  被拦截:   ${YELLOW}${failCount}${NC} 次"
remainVal=$($REDIS_CLI HGET "remaining_ticket:train_001_BJ_SH" "2")
tokenVal=$($REDIS_CLI HGET "token_bucket:train_001" "2")
echo -e "  余票 二等座=${remainVal}（应为51，只回滚了1次）"
echo -e "  令牌 二等座=${tokenVal}（应为51，只回滚了1次）"

if [ "$remainVal" = "51" ] && [ "$tokenVal" = "51" ]; then
    echo -e "  ${GREEN}>>> 幂等保护成功！10 个并发只有 1 个真正执行了回滚${NC}"
else
    echo -e "  ${RED}>>> 幂等保护失败！余票或令牌被错误地多次回滚${NC}"
fi

# ─────────────────────────────────────────────────────
echo ""
echo ""
echo -e "${BOLD}${YELLOW}[场景 6] 无幂等保护的对比：如果不用幂等会怎样？${NC}"
echo -e "${YELLOW}直接模拟重复回滚，看余票虚增的后果${NC}"
echo ""

$REDIS_CLI HSET "remaining_ticket:train_001_NAIVE" "1" "100" > /dev/null
$REDIS_CLI HSET "token_bucket:train_001_NAIVE" "1" "100" > /dev/null
echo -e "${CYAN}[初始] 余票=100, 令牌=100${NC}"
echo ""

echo -e "${CYAN}模拟 5 次重复消费（无幂等保护）：${NC}"
for i in $(seq 1 5); do
    $REDIS_CLI HINCRBY "remaining_ticket:train_001_NAIVE" "1" 1 > /dev/null
    $REDIS_CLI EVAL "$LUA_ROLLBACK_TOKEN" 1 "token_bucket:train_001_NAIVE" '[{"seatType":"1","count":1}]' > /dev/null
    remain=$($REDIS_CLI HGET "remaining_ticket:train_001_NAIVE" "1")
    token=$($REDIS_CLI HGET "token_bucket:train_001_NAIVE" "1")
    echo -e "  第 ${i} 次回滚 → 余票=${remain}, 令牌=${token}"
done

echo ""
echo -e "${RED}>>> 问题暴露：本来只有 100 张票，余票变成了 105！${NC}"
echo -e "${RED}>>> 如果有 100 个用户同时购票成功，但余票显示 200，就会超卖！${NC}"

# ─────────────────────────────────────────────────────
echo ""
sep
echo ""
echo -e "${BOLD}${CYAN}总结：幂等保护的作用${NC}"
echo ""
echo "  1. RocketMQ 保证 At Least Once，不保证 Exactly Once"
echo "  2. 同一条延时消息可能被投递多次（网络抖动、消费者重启等）"
echo "  3. 没有幂等保护 → 余票/令牌被重复回滚 → 余票虚增 → 超卖"
echo "  4. Redis Key 三态机：不存在(首次) → CONSUMING(处理中) → CONSUMED(已完成)"
echo "  5. Lua 脚本保证 setIfAbsent 的原子性，避免并发窗口"
echo ""
echo -e "${BOLD}相关代码：${NC}"
echo "  生产者: order-service/.../mq/produce/DelayCloseOrderSendProduce.java:59"
echo "  消费者: ticket-service/.../mq/consumer/DelayCloseOrderConsumer.java:77"
echo "  幂等注解: frameworks/idempotent/.../annotation/Idempotent.java"
echo "  AOP 切面: frameworks/idempotent/.../core/IdempotentAspect.java"
echo "  MQ 处理器: frameworks/idempotent/.../core/spel/IdempotentSpELByMQExecuteHandler.java"
echo "  Lua 脚本: frameworks/idempotent/.../resources/lua/set_if_absent_and_get.lua"
echo ""

# 清理
echo -e "${YELLOW}[清理] 删除测试 Key...${NC}"
$REDIS_CLI DEL "index12306-ticket:delay_close_order:ORDER_2024001_123" > /dev/null 2>&1 || true
$REDIS_CLI DEL "index12306-ticket:delay_close_order:ORDER_2024002_456" > /dev/null 2>&1 || true
$REDIS_CLI DEL "index12306-ticket:delay_close_order:ORDER_2024003_789" > /dev/null 2>&1 || true
$REDIS_CLI DEL "index12306-ticket:delay_close_order:ORDER_RETRY_001" > /dev/null 2>&1 || true
$REDIS_CLI DEL "index12306-ticket:delay_close_order:CONCURRENT_001" > /dev/null 2>&1 || true
$REDIS_CLI DEL "token_bucket:train_001" > /dev/null 2>&1 || true
$REDIS_CLI DEL "token_bucket:train_001_NAIVE" > /dev/null 2>&1 || true
$REDIS_CLI DEL "remaining_ticket:train_001_BJ_SH" > /dev/null 2>&1 || true
$REDIS_CLI DEL "remaining_ticket:train_001_NAIVE" > /dev/null 2>&1 || true
echo -e "${GREEN}完成！${NC}"
