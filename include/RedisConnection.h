#pragma once
#include <cstdint>
#include <chrono>
#include<memory>
#include <string>

#include <hiredis/hiredis.h>
using namespace std::chrono_literals;
//连接类，符合RAII
struct RedisConnection
{
    redisContext* m_ctx = nullptr; 
    // 上次使用时间，池子用它淘汰空闲连接              
    std::chrono::steady_clock::time_point tp;    

    /*
     * 参数 host：服务器地址
     * 参数 port：端口号
     * 参数 passWd：密码；传空串表示服务端没配 requirepass，跳过 AUTH
     * 参数 connectTimeoutMs：连接超时毫秒数（配置文件里的 connectTimeoutMs）
     * 返回值：true 建连接和 AUTH 都成功；false 任一步失败（内部已释放，不会留半条连接）
     * 作用：初始化连接：建 TCP → 设超时 → AUTH
     */
    bool initConnection(const std::string& host, uint16_t port = 6379,
                        const std::string& passWd = "", std::chrono::milliseconds connectTimeoutMs = 2000ms);

    /*
     * 参数 timeout：本次探活用的超时；只对这一次 PING 生效，成功时用完会还原
     * 返回值：true 服务端回了 PONG；false 连接已死、超时或命令失败
     * 作用：PING 探活，判断这条连接还能不能用
     */
    bool Ping(std::chrono::milliseconds timeout = 2000ms);

    /*
     *参数 con: 无
     *返回值：无
     *作用：主动释放redis连接对象资源和连接池连接对象资源
     */
    void freeConnection();
    /*
     * 参数：无
     * 返回值：无
     * 作用：销毁连接，释放 m_ctx
     */
    ~RedisConnection();
    
    /*
     * 参数：同初始化连接
     * 返回值：无
     * 作用：初始化即获取资源
     */
    RedisConnection(const std::string& host, uint16_t port = 6379,
                        const std::string& passWd = "", std::chrono::milliseconds connectTimeoutMs = 2000ms);
     

    /*
     * 参数：无
     * 返回值：无
     * 作用：把时间戳更新为现在
     */
    void setTimeStamp();
};
