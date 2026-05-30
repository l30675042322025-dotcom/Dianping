package com.hmdp.service.impl;

import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.Result;
import com.hmdp.entity.ShopType;
import com.hmdp.mapper.ShopTypeMapper;
import com.hmdp.service.IShopTypeService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.Collections;
import java.util.List;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
public class ShopTypeServiceImpl extends ServiceImpl<ShopTypeMapper, ShopType> implements IShopTypeService {

    @Autowired
    private StringRedisTemplate stringRedisTemplate;
    @Override
    public List<ShopType> getAll() {
        //1.从redis中查询所有分类信息
        String typeListJson = stringRedisTemplate.opsForValue().get("shop_type");
        //2.判断是否为空
        if (StrUtil.isNotBlank(typeListJson)) {
            //3.不为空，则直接返回,将String转换为list<ShopType>
            return JSONUtil.toList(JSONUtil.parseArray(typeListJson), ShopType.class);
        }
        System.out.println("从redis中查询到的分类信息："+typeListJson);
        //4.为空，则查询数据库
        List<ShopType> typeList =query().orderByAsc("sort").list();
        System.out.println("数据库查询结果："+typeList);

        //5.将其缓存到redis中
        stringRedisTemplate.opsForValue().set("shop_type",  JSONUtil.toJsonStr(typeList));
        return typeList;
    }
}
