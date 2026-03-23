package com.hmdp.service.impl;

import cn.hutool.core.util.StrUtil;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.hmdp.dto.Result;
import com.hmdp.entity.Shop;
import com.hmdp.mapper.ShopMapper;
import com.hmdp.service.IShopService;
import com.hmdp.utils.CacheClient;
import com.hmdp.utils.SystemConstants;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.geo.Distance;
import org.springframework.data.geo.GeoResult;
import org.springframework.data.geo.GeoResults;
import org.springframework.data.redis.connection.RedisGeoCommands;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.domain.geo.GeoReference;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.PostConstruct;
import javax.annotation.Resource;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.hmdp.utils.RedisConstants.*;

/**
 * <p>
 * 服务实现类
 * </p>
 */
@Slf4j
@Service
public class ShopServiceImpl extends ServiceImpl<ShopMapper, Shop> implements IShopService {

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Resource
    private CacheClient cacheClient;

    @Resource
    private org.redisson.api.RedissonClient redissonClient;

    private org.redisson.api.RBloomFilter<Long> shopBloomFilter;

    /**
     * Caffeine 一级缓存：
     * 针对商户信息，本地缓存 60 秒，最大存放 1000 个商户
     */
    private final Cache<Long, Shop> SHOP_CACHE = Caffeine.newBuilder()
            .initialCapacity(100)
            .maximumSize(1000)
            .expireAfterWrite(60, TimeUnit.SECONDS)
            .build();

    @PostConstruct
    public void init() {
        // 1. 初始化布隆过滤器
        shopBloomFilter = redissonClient.getBloomFilter("bloom:shop");
        
        // 2. 尝试初始化 (10000容量, 3%误差)
        shopBloomFilter.tryInit(10000L, 0.03);

        // 3. 预热商户 ID
        log.info("开始预热商户布隆过滤器...");
        try {
            // 使用更稳健的查询方式
            List<Object> idObjs = this.listObjs(Wrappers.<Shop>lambdaQuery().select(Shop::getId));
            if (idObjs != null && !idObjs.isEmpty()) {
                idObjs.forEach(obj -> {
                    if (obj != null) {
                        shopBloomFilter.add(Long.valueOf(obj.toString()));
                    }
                });
                log.info("商户布隆过滤器预热完成，共计 {} 个 ID", idObjs.size());
            }
        } catch (Exception e) {
            log.error("布隆过滤器预热失败", e);
        }
    }

    @Override
    public Result queryById(Long id) {
        // 1. 先从 Caffeine 一级缓存中查找 (极致性能：内存读取)
        Shop shop = SHOP_CACHE.getIfPresent(id);
        if (shop != null) {
            log.debug("命中 Caffeine 一级缓存，商户ID: {}", id);
            return Result.ok(shop);
        }

        // 2. 一级缓存未命中，再进行布隆过滤器拦截 (简历核心亮点)
        // 只有在需要进行网络 IO 前，才利用布隆过滤器拦截非法请求
        if (!shopBloomFilter.contains(id)) {
            log.warn("检测到缓存穿透请求，布隆过滤器拦截，商户ID: {}", id);
            return Result.fail("店铺不存在！");
        }

        // 3. 布隆过滤器通过，从 Redis 二级缓存中查找（包含数据库查询逻辑）
        // 内部使用了 RedisData 和 缓存穿透解决逻辑
        shop = cacheClient.queryWithPassThrough(CACHE_SHOP_KEY, id, Shop.class, this::getById, CACHE_SHOP_TTL, TimeUnit.SECONDS);

        if (shop == null) {
            return Result.fail("店铺不存在！");
        }

        // 3. 查到后，回填至 Caffeine 一级缓存
        SHOP_CACHE.put(id, shop);
        return Result.ok(shop);
    }

    @Override
    @Transactional
    public Result update(Shop shop) {
        Long id = shop.getId();
        if (id == null) {
            return Result.fail("店铺id不能为空!");
        }
        // 1. 更新数据库
        updateById(shop);
        // 2. 删除 Redis 二级缓存
        stringRedisTemplate.delete(CACHE_SHOP_KEY + id);
        // 3. 失效 Caffeine 一级缓存 (保障一致性)
        SHOP_CACHE.invalidate(id);
        
        return Result.ok();
    }

    @Override
    public Result queryShopByType(Integer typeId, Integer current, Double x, Double y) {
        if (x == null || y == null) {
            Page<Shop> page = query()
                    .eq("type_id", typeId)
                    .page(new Page<>(current, SystemConstants.DEFAULT_PAGE_SIZE));
            return Result.ok(page.getRecords());
        }
        int from = (current - 1) * SystemConstants.DEFAULT_PAGE_SIZE;
        int end = current * SystemConstants.DEFAULT_PAGE_SIZE;

        String key = SHOP_GEO_KEY + typeId;
        GeoResults<RedisGeoCommands.GeoLocation<String>> results = stringRedisTemplate.opsForGeo()
                .search(
                        key,
                        GeoReference.fromCoordinate(x, y),
                        new Distance(5000),
                        RedisGeoCommands.GeoRadiusCommandArgs.newGeoRadiusArgs().includeCoordinates().limit(end)
                );
        if (results == null) {
            return Result.ok(Collections.emptyList());
        }
        List<GeoResult<RedisGeoCommands.GeoLocation<String>>> list = results.getContent();
        if (list.size() <= from){
            return Result.ok(Collections.emptyList());
        }
        List<Long> ids = new ArrayList<>(list.size());
        Map<String, Distance> distanceMap = new HashMap<>(list.size());
        list.stream().skip(from).forEach(result -> {
            String shopIdStr = result.getContent().getName();
            ids.add(Long.parseLong(shopIdStr));
            Distance distance = result.getDistance();
            distanceMap.put(shopIdStr, distance);
        });
        String idStr = StrUtil.join(",", ids);
        List<Shop> shops = query().in("id", ids).last("ORDER BY FIELD(id," + idStr + ")").list();
        for (Shop shop : shops) {
            shop.setDistance(distanceMap.get(shop.getId().toString()).getValue());
        }
        return Result.ok(shops);
    }
}
