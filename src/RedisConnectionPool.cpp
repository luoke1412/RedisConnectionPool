#include"../include/RedisDAO.h"
#include"../include/RedisConnection.h"
#include"../include/RedisConnectionPool.h"
#include <nlohmann/json.hpp>
using json = nlohmann::json;

    void RedisConnectionPool::returnCon(conPtr conptr)
    {
        //每次插入队列之前都要更新时间戳
        conptr->setTimeStamp();
        idleCons.emplace(std::move(conptr));
    std::cout << "[pool] returnCon" << std::endl;
    } 

    void RedisConnectionPool::initDeleter()
    {
        deleter=[this](RedisConnection* con){
            // //归还连接
            // if(run)
            // {
                // //加锁归还
                // std::lock_guard<std::mutex>lock(mtx);
                // {
                //     idleCons.push(conPtr(con,deleter));
                // }
            //     //通知
            // }
            // //清理资源
            // else{
            //     delete con;
            //     con=nullptr;
            //     //析构时清理m_ctx
            // }

            //统一归还，让池子清理资源
            //加锁归还
                std::lock_guard<std::mutex>lock(mtx);
                {
                    returnCon(conPtr(con,deleter));
                }
                cv.notify_all();
        };
    }

    void RedisConnectionPool::initCon()
    {
        for(int i=0;i<initSize;i++)
        {
            //RedisConnection* con=new RedisConnection;
            //RedisConnection con;
            //conPtr con=std::make_unique<RedisConnection>();
            conPtr con(new RedisConnection(host,port,passWd,connectTimeoutMs),deleter);
            idleCons.push(std::move(con));
        }
       

    std::cout << "[pool] initCon" << std::endl;
    }
    conPtr RedisConnectionPool::acquireCon()
    {
        if(!run)
        {
            std::cout<<"pool is stopped!\n";
            return nullptr;
        } 
        conPtr con=nullptr;
        {
            std::unique_lock<std::mutex>lock(mtx);
            auto ret=cv.wait_for(lock,acquireTimeoutMs,[this](){
                return !run||!idleCons.empty();
            });
            if(!ret) 
            {
                std::cout<<"acquire timeout!\n"; //超时的情况
                return nullptr;
            }
            if(!run) 
            {
                std::cout<<"pool is stopped!\n";
                return nullptr;
            }

                //能够成功获取连接
                con=std::move(idleCons.front());
                idleCons.pop();
        }
        cv.notify_all();
        std::cout << "[pool] acquireCon" << std::endl;
        return std::move(con);
    
    }

    void RedisConnectionPool::createCon()
    {
       
        while(run)
        {
            {
                std::unique_lock<std::mutex>lock(mtx);
                //cv.wait(lock,[this](){return curentSize<initSize;});   不判断run，永远沉睡
                cv.wait(lock,[this](){return !run||curentSize<initSize;});
                if(run)
                {
                    //构造
                    idleCons.emplace(conPtr(new RedisConnection(host,port,passWd,connectTimeoutMs),deleter));
                }
                else break;
            }
            curentSize++;
            cv.notify_all();
        }
        std::cout<<"creator is over\n";
        return;
    std::cout << "[pool] createCon" << std::endl;
    }

    void RedisConnectionPool::inspectCon()
    {
        while(run)
        {
            std::this_thread::sleep_for(inspectIntervalSec);
            if(!run) return; 

            {
                std::lock_guard<std::mutex>lock(mtx);
                //出队检查超时,run置为0立马停手
                while(run&&!idleCons.empty())
                {
                    

                    /* front是引用返回
                    pop() 会销毁队首元素，于是 con 当场变成悬垂引用（dangling reference）。
                    之后任何一次 con-> 都是 UB。而且这种 bug 特别阴险：
                    空壳的 unique_ptr 析构时 deleter 拿到 nullptr 什么都不做，所以不崩溃、不报错，
                    只是你拿到的指针指向一块已经被 redisFree 掉的内存——偶发段错误，或者更糟，读到别人复用的脏数据
                    必须在 pop 之前把资源摘走*/
                    // auto& con=idleCons.front();
                    // idleCons.pop();

                    auto con=std::move(idleCons.front());
                    //销毁空指针
                    idleCons.pop(); 

                    if(std::chrono::steady_clock::now()-con->tp>=maxIdleSec)
                    {
                        con.release()->freeConnection();
                        curentSize--;
                    }
                }  

                //对剩下的一半发PING包
                int half=idleCons.size()/2;
                for(int i=0;i<half;i++)
                {
                    if(!run) //全部归还
                    {
                        while(!checkCons.empty())
                        {
                            returnCon(std::move(checkCons.back()));
                            checkCons.pop_back();
                        }
                        return;
                    }
                    checkCons.emplace_back(std::move(idleCons.front()));
                    idleCons.pop();
                }
            }

            //执行PING命令
            for(auto&con:checkCons)
            {
               if(!run||!con->Ping())
               {
                    //手动销毁连接
                    con.release()->freeConnection();
                    //策略：一个连接超时则全部归还
                    if(!run) 
                    {
                        while(!checkCons.empty())
                        {
                            returnCon(std::move(checkCons.back()));
                            checkCons.pop_back();
                        }
                        return;
                    }
               }
                
            }
            //空指针清空
            checkCons.clear();
        }
    std::cout << "[pool] inspectCon" << std::endl;
    }


    bool RedisConnectionPool::readconf(const std::string&path)
    {
         std::ifstream infile;
        infile.open(path,std::ios::in);
        if(infile.is_open()==0)
        {
            std::cerr<<"open error";
            return false;
        }
       json cfg;
        try
        {
            infile >> cfg;          // 一步解析整个 JSON
        }
        catch (const json::parse_error& e)
        {
            std::cerr << "JSON parse error: " << e.what()
                    << " (byte " << e.byte << ")" << std::endl;
            infile.close();
            return false;
        }
        infile.close();

        try
        {
            //解析reids
            host = cfg.at("redis").at("host").get<std::string>();
           passWd = cfg.at("redis").at("passWd").get<std::string>();
           port = cfg.at("redis").at("port").get<std::uint16_t>();

            //解析pool
            initSize = cfg.at("pool").at("initSize").get<int>();
            maxSize  = cfg.at("pool").at("maxSize").get<int>();
            //解析timeout
            acquireTimeoutMs = std::chrono::milliseconds(cfg.at("timeout").at("acquireTimeoutMs").get<int>());
            connectTimeoutMs = std::chrono::milliseconds(cfg.at("timeout").at("connectTimeoutMs").get<int>());
            //解析inspect
            inspectIntervalSec = std::chrono::seconds(cfg.at("inspect").at("inspectIntervalSec").get<int>());
            maxIdleSec = std::chrono::seconds(cfg.at("inspect").at("maxIdleSec").get<int>());
            pingTimeoutSec = std::chrono::seconds(cfg.at("inspect").at("pingTimeoutSec").get<int>());
        }
        catch (const json::out_of_range& e)
        {
            // 字段缺失
            std::cerr << "config missing field: " << e.what() << std::endl;
            return false;
        }
        catch (const json::type_error& e)
        {
            // 类型不对，比如把 "abc" 读成 int
            std::cerr << "config type error: " << e.what() << std::endl;
            return false;
        }

        curentSize=initSize;
        return true;
    } 

    
    RedisConnectionPool::RedisConnectionPool()
    {
    std::cout << "[pool] RedisConnectionPool" << std::endl;
    }

    RedisConnectionPool::~RedisConnectionPool()
    {
        run=0;
        cv.notify_all();
        //等待回收连接池线程资源
        threads[0].join();
        std::cout<<"creator is killed\n";
        threads[1].join();
        std::cout<<"inspector is killed\n";
         //等待，保证业务线程能归还连接
        {
        std::unique_lock<std::mutex>lock(mtx);
        cv.wait(lock,[this](){return curentSize==idleCons.size();});
        }
        
        //释放连接资源
        while(!idleCons.empty())
        {
            auto con=std::move(idleCons.front());
            idleCons.pop();
            con->freeConnection();
        } 
    std::cout << "[pool] ~RedisConnectionPool" << std::endl;
    }

    RedisConnectionPool& RedisConnectionPool::getInstance()
    {
        static RedisConnectionPool redisPool;
        return redisPool;
    }

    void RedisConnectionPool::start(const std::string&path)
    {
        readconf(path);
        initDeleter();
        initCon();
        run=1;

        //创建线程开始工作
        // std::thread creator(createCon);
        // std::thread inspector(inspectCon);

        // creator.detach();
        // inspector.detach(); //不用在析构里join，直接交给OS释放。 父亲只需要阻塞在队列就行了
        /***
         *  detach 会让析构和线程赛跑
         * 考虑这种情况，当业务线程和连接池线程都空闲着的时候，curentSize=idlecons.size()
         * 连接池先析构了， mtx、cv、idleCons 全销毁了，这时让连接池线程去读一个不存在了的run
         */
        

        threads.emplace_back(&RedisConnectionPool::createCon, this);
        threads.emplace_back(&RedisConnectionPool::inspectCon, this);

        // 阻塞   阻塞就没法释放资源了  
        // creator.join();
        // inspector.join();
    std::cout << "[pool] start" << std::endl;
    }