# 黑马点评

一个基于 Spring Boot + Redis 的本地生活服务平台，类似于大众点评，提供商铺查询、优惠券秒杀、探店笔记、社交互动等功能。

## 技术栈

### 后端
- Spring Boot 2.3.12
- MyBatis Plus 3.4.3
- Redis
- MySQL 5.x
- Lombok
- Hutool 5.7.17

### 前端
- Nginx 1.18.0
- Vue.js 2.x
- Element UI

## 项目启动

### 环境要求
- JDK 1.8+
- MySQL 5.7+
- Redis 6.0+
- Nginx 1.18.0+

### 启动步骤

1. **数据库配置**
   - 创建数据库 `hmdp`
   - 导入数据库脚本
   - 修改 `application.yaml` 中的数据库连接配置

2. **启动 Redis**
   ```bash
   redis-server
   ```

3. **启动后端服务**
   ```bash
   cd hm-dianping
   mvn spring-boot:run
   ```
   后端服务默认运行在 `http://localhost:8081`

4. **启动前端服务**
   ```bash
   cd nginx-1.18.0
   start nginx
   ```
   前端页面默认访问 `http://localhost`

### 配置说明

- 后端配置文件：`hm-dianping/src/main/resources/application.yaml`
- Nginx配置文件：`nginx-1.18.0/conf/nginx.conf`
- 默认数据库账号：root / 123456
- 默认Redis地址：127.0.0.1:6379

## 功能模块

- 用户登录注册
- 商铺信息查询
- 优惠券秒杀
- 探店笔记发布
- 社交互动（点赞、关注）
