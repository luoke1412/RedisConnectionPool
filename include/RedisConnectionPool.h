#pragma once
#include<iostream>
#include<fstream>
#include<stdio.h>
#include<hiredis/hiredis.h>
#include<thread>
#include<condition_variable>
#include<mutex>
#include<queue>
#include<atomic>
#include<memory>
#include<functional>
#include<math.h>
class RedisDAO; 
//自定义智能指针删除器类型
using RedisConDeleter=std::function<void(RedisConnection*)>;
using conPtr=std::unique_ptr<RedisConnection,RedisConDeleter>; 
class RedisConnectionPool
{
private:
    
    /*与连接池资源相关属性*/
    //空闲队列，存储独享指针包裹的连接对象
    std::queue<conPtr> idleCons;
    //存储创建出来的线程
    std::vector<std::thread> threads;
    //检测容器
    std::vector<conPtr>checkCons;
     /*与互斥和同步有关*/
    std::mutex mtx; 
    std::condition_variable cv;

    // ============================================================
    // 均从配置文件中读
    // ============================================================
    /*池子的大小*/
    int initSize;
    int maxSize;
    //当前连接数:包含在空闲队列的和借出去的
    int curentSize;

    /*时间*/
    //巡检间隔时间，单位秒
    std::chrono::seconds inspectIntervalSec;
    //ping超时时间，单位秒  
    std::chrono::seconds pingTimeoutSec;
    //连接获取超时时间，单位毫秒
    std::chrono::milliseconds acquireTimeoutMs;
    //最大空闲时间，单位秒
    std::chrono::seconds maxIdleSec;
    //连接超时时间
    std::chrono::milliseconds connectTimeoutMs;

    /*与连接相关的配置信息*/
    uint16_t port; 
    std::string passWd;
    std::string host;
// ============================================================
// 
// ============================================================
    //标记是否运行
    std::atomic_bool run;  
    //自定义删除器对象
    RedisConDeleter deleter;

    /*定义核心方法*/
    //初始化连接,需要检验连接是否异常
    bool initCon();
    //从队列中获取连接(消费者) 请求方需要校验
    public:  conPtr acquireCon();
    //生产连接(生产者)
    private: void createCon();
    //巡检队列:空闲超时+PING
    void inspectCon();
    //封装一个归还连接到队列的方法
    void returnCon(conPtr conptr);
    
    /*定义辅助方法*/
    //解析配置文件，初始化配置属性
    private: bool readconf(const std::string&path); 
    //初始化自定义智能指针删除器(检查run，如果还在运行，那么执行归还连接。如果停止运行，则执行释放m_ctxConnection资源)
    void initDeleter();

    /*单例模式操作*/
    //调用readconf初始化池子属性
    RedisConnectionPool();

    RedisConnectionPool(const RedisConnectionPool& con)=delete;
    RedisConnectionPool& operator=(const RedisConnectionPool&)=delete;
    RedisConnectionPool(RedisConnectionPool&& con)=delete;
    RedisConnectionPool& operator=(RedisConnectionPool&&)=delete;
public:

    //对外提供创建唯一实例的接口 (这里引用了就只是起别名，而不是拷贝)
    static RedisConnectionPool& getInstance();
    //启动连接池，程序的入口
    void start(const std::string&path);  
    //资源释放
     ~RedisConnectionPool();

    //借出数量(用于测并发峰值)
    std::atomic_int borrow{0};
    std::atomic_int& getborrow(){return borrow;}; 
    //并发峰值
    std::atomic_int peek{0};
    void setpeek(){peek=peek>borrow?peek.load():borrow.load();}; //显式取出 
    std::atomic_int& getpeek(){return peek;}; 
};
