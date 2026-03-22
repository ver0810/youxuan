package com.hmdp;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.bean.copier.CopyOptions;
import com.hmdp.dto.UserDTO;
import com.hmdp.entity.Shop;
import com.hmdp.entity.User;
import com.hmdp.service.IUserService;
import com.hmdp.service.impl.ShopServiceImpl;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.geo.Point;
import org.springframework.data.redis.connection.RedisGeoCommands;
import org.springframework.data.redis.core.StringRedisTemplate;

import javax.annotation.Resource;
import java.io.FileWriter;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.hmdp.utils.RedisConstants.*;

@Slf4j
@SpringBootTest
class HmDianPingApplicationTests {

    @Resource
    private IUserService userService;
    @Resource
    private ShopServiceImpl shopService;
    @Resource
    private StringRedisTemplate stringRedisTemplate;


    @Test
    void testHyperLogLog() {
        String[] values = new String[1000];
        int j = 0;
        for (int i = 0; i < 1000000; i++) {
            j = i % 1000;
            values[j] = "user_" + i;
            if (j == 999) {
                // 发送到redis
                stringRedisTemplate.opsForHyperLogLog().add("hl2", values);

            }
        }
        // 统计数量
        Long count = stringRedisTemplate.opsForHyperLogLog().size("hl2");
        System.out.println("count == " + count);
    }
    @Test
    void loadShopData() {
        // 查询店铺信息
        List<Shop> list = shopService.list();
        // 把店铺分组按照typeId分组，id一致的放到一个集合
        Map<Long, List<Shop>> map = list.stream().collect(Collectors.groupingBy(Shop::getTypeId));
        // 分组后写入redis
        for (Map.Entry<Long, List<Shop>> entry : map.entrySet()) {
            // 获取类型id
            Long typeId = entry.getKey();
            String key = SHOP_GEO_KEY + typeId;
            // 获取同类型的店铺集合
            List<Shop> value = entry.getValue();
            List<RedisGeoCommands.GeoLocation<String>> locations = new ArrayList<>(value.size());
            // 写入redis geoadd key 经度 纬度 member
            for (Shop shop : value) {
                locations.add(new RedisGeoCommands.GeoLocation<>(
                        shop.getId().toString(),
                        new Point(shop.getX(), shop.getY())
                ));
            }
            stringRedisTemplate.opsForGeo().add(key, locations);
        }


    }

//    @Test
//    void getTokensAndWriteFiles() throws IOException {
//        // 1. 查询前1000个用户
//        List<User> users = userService.lambdaQuery().last("limit 1000").list();
//
//        FileWriter fr = new FileWriter("D:\\CodeAndProjects\\JavaProjects\\tokens.txt");
//
//        for (User user : users) {
//            // 2. 生成随机Token
//            String token = UUID.randomUUID().toString();
//
//            // 3. 构建用户数据存入Redis（模拟登录状态）
//            UserDTO userDTO = BeanUtil.copyProperties(user, UserDTO.class);
//            Map<String, Object> userMap = BeanUtil.beanToMap(userDTO, new HashMap<>(),
//                    CopyOptions.create()
//                            .setIgnoreNullValue(true)
//                            .setFieldValueEditor((fieldName, fieldValue) -> fieldValue.toString()));
//
//            // 4. 存入Redis（关键：让拦截器能识别这个Token）
//            String tokenKey = LOGIN_USER_KEY + token;
//            stringRedisTemplate.opsForHash().putAll(tokenKey, userMap);
//            stringRedisTemplate.expire(tokenKey, LOGIN_USER_TTL, TimeUnit.MINUTES);
//
//            // 5. 写入文件供JMeter使用
//            fr.append(token);
//            fr.append("\n");
//        }
//        fr.close();
//    }
}
