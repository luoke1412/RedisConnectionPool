#pragma once

#include <cstdint>
#include <stdio.h>
#include <string>
#include <chrono>

#include <hiredis/hiredis.h>
#include "RedisConnection.h"

/*
 * 类作用：只做增删改查。不负责连接的创建和销毁
 * 连接从外面借：RedisConnection 的生命周期由连接池管，
 * DAO 只是把它拿过来发命令，析构时不会碰连接
 */
class RedisDAO
{
public:
    /*
     * 参数 conn：一条已经建好的连接（引用，不拷贝）
     * 返回值：无
     * 作用：构造 DAO，借用连接；不拥有它
     */
    explicit RedisDAO(RedisConnection& conn);

    /*
     * 参数：无
     * 返回值：无
     * 作用：析构；什么都不做（连接归池子管，这里不能 Close）
     */
    ~RedisDAO();


    /*
     * 参数 key：键名
     * 参数 value：要写入的值
     * 返回值：true 设置成功；false 失败
     * 作用：SET key value，写入一个字符串
     */
    bool Set(const std::string& key, const std::string& value);

    /*
     * 参数 key：键名
     * 参数 value：查询结果会填到这里
     * 返回值：true key 存在且读取成功；false key 不存在或失败
     * 作用：GET key，读取一个字符串
     */
    bool Get(const std::string& key, std::string& value);

    /*
     * 参数 key：列表的键名
     * 参数 value：要插入的值
     * 返回值：true 插入成功；false 失败
     * 作用：LPUSH，从列表头部插入一个值
     */
    bool LPush(const std::string& key, const std::string& value);

    /*
     * 参数 key：列表的键名
     * 参数 value：要插入的值
     * 返回值：true 插入成功；false 失败
     * 作用：RPUSH，从列表尾部插入一个值
     */
    bool RPush(const std::string& key, const std::string& value);

    /*
     * 参数 key：列表的键名
     * 参数 value：弹出的值会填到这里
     * 返回值：true 弹出成功；false 列表为空或失败
     * 作用：LPOP，从列表头部弹出一个值
     */
    bool LPop(const std::string& key, std::string& value);

    /*
     * 参数 key：列表的键名
     * 参数 value：弹出的值会填到这里
     * 返回值：true 弹出成功；false 列表为空或失败
     * 作用：RPOP，从列表尾部弹出一个值
     */
    bool RPop(const std::string& key, std::string& value);

    /*
     * 参数 key：哈希表的键名
     * 参数 hkey：哈希表中的字段名
     * 参数 value：字段的值
     * 返回值：true 设置成功（新增或覆盖）；false 失败
     * 作用：HSET key field value，设置哈希表中的一个字段
     */
    bool HSet(const std::string& key, const std::string& hkey, const std::string& value);

    /*
     * 参数 key：哈希表的键名
     * 参数 hkey：哈希表中的字段名
     * 参数 hvalue：字段的值（可以含 '\0'）
     * 参数 hvaluelen：value 的准确字节数
     * 返回值：true 设置成功；false 失败
     * 作用：HSET 的二进制安全版本，用于存图片、序列化数据等
     */
    bool HSet(const char* key, const char* hkey, const char* hvalue, size_t hvaluelen);

    /*
     * 参数 key：哈希表的键名
     * 参数 hkey：哈希表中的字段名
     * 返回值：字段的值；字段不存在时返回空串
     * 作用：HGET key field，读取哈希表中的一个字段
     */
    std::string HGet(const std::string& key, const std::string& hkey);

    /*
     * 参数 key：要删除的键名
     * 返回值：true 命令执行成功；false 失败
     * 作用：DEL key，删除一个键（键本来不存在也返回 true）
     */
    bool Del(const std::string& key);

    /*
     * 参数 key：要判断的键名
     * 返回值：true key 存在；false key 不存在或失败
     * 作用：EXISTS key，判断键是否存在
     */
    bool ExistsKey(const std::string& key);

private:
    /*
     * 参数 fmt：命令格式串，写法和 redisCommand 一样
     * 参数 ...：格式串中的可变参数
     * 返回值：服务端回复对象；失败返回 nullptr
     * 作用：所有命令的统一出口，内部调用 redisvCommand
     */
    redisReply* Command(const char* fmt, ...);
     // 借来的连接，不拥有
    RedisConnection& con;  
};
