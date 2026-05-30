package com.hmdp.utils;

import lombok.Data;

import java.time.LocalDateTime;

@Data
public class RedisData {
    //逻辑过期时间,可以让shop继承这个类，就带有逻辑过期字段了；也可以在RedisData类中添加data字段
    private LocalDateTime expireTime;
    private Object data;
}
