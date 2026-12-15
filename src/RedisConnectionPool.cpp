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
   // std::cout << "[pool] returnCon" << std::endl;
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
            if(con==nullptr) return;
            {
                std::lock_guard<std::mutex>lock(mtx);
                if(con->m_ctx!=nullptr)
                {
                    returnCon(conPtr(con,deleter));
                }
                else
                {
                    con->freeConnection();   //死连接不归还，直接释放
                }
                borrow--;
            }
            cv.notify_all();
                
        };
    }

    bool RedisConnectionPool::initCon()
    {
        for(int i=0;i<initSize;i++)
        {
            RedisConnection* con=new RedisConnection;
            if(!con->initConnection(host,port,passWd,connectTimeoutMs))
            {
                std::cerr<<"initConnection error\n";
                con->freeConnection();
                return false;
            }
            conPtr conptr(con,deleter);
            idleCons.push(std::move(conptr));
            curentSize++;
        }
        return true;
    }
    conPtr RedisConnectionPool::acquireCon()
    {
        if(!run)
        {
            //std::cout<<"pool is stopped!\n";
            return nullptr;
        } 
         conPtr conptr=nullptr;
        {
            std::unique_lock<std::mutex>lock(mtx);
            auto ret=cv.wait_for(lock,acquireTimeoutMs,[this](){
                return !run||!idleCons.empty();
            });
           

            if(!ret) 
            {
              //  std::cout<<"acquire timeout!\n"; //超时的情况
                return nullptr;
            }
            if(!run) 
            {
              //  std::cout<<"pool is stopped!\n";
                return nullptr;
            }

                //能够成功获取连接
                conptr=std::move(idleCons.front());
                idleCons.pop();
                borrow++;
                setpeek();
        }
        cv.notify_all();
       // std::cout << "[pool] acquireCon" << std::endl;
        return std::move(conptr);
    
    }
    /**
     * 具体实现流程：
     * 先在锁外创建出连接，然后抢锁，如果满足条件：此时池子准备停止了/此时队列中连接的数量为空并且
     * 总连接数是小于最大连接数的时候，就可以继续执行。  反之阻塞
     * 
     * 条件满足后继续进行判断，如果是池子停止了，那么销毁刚刚生产的连接后退出，准备被回收
     * 否则就是把生产的连接添加到队列，再通知消费者可以来消费了
     */
    void RedisConnectionPool::createCon()
    {
       
        while(run)
        {
            RedisConnection* con=new RedisConnection;
            if(!con->initConnection(host,port,passWd,connectTimeoutMs))
            {
                std::cerr<<"createCon error\n";
                con->freeConnection();
                std::this_thread::sleep_for(std::chrono::seconds(1));  //退避，别空转刷屏
                continue;
            }
            //提前做出来
            conPtr conptr(con,deleter);
            {
                std::unique_lock<std::mutex>lock(mtx);
                //cv.wait(lock,[this](){return curentSize<initSize;});   不判断run，永远沉睡
                //cv.wait(lock,[this](){return !run||curentSize<initSize;});  进门条件错了
                cv.wait(lock,[this](){return !run||(curentSize<maxSize&&idleCons.empty());});
                                                            //idleCons.empty():这才是按需造
                if(run)
                {
                    //构造  new RedisConnection(...) 里要做 TCP connect + AUTH,属于锁里做IO了
                    //idleCons.emplace(conPtr(new RedisConnection(host,port,passWd,connectTimeoutMs),deleter));
                    idleCons.push(std::move(conptr));
                     curentSize++;
                 //    std::cout<<"[creator]:"<<curentSize<<" "<<idleCons.size()<<"\n";
                }
                else{
                    auto con=conptr.release();
                    con->freeConnection();
                } 
            }
           
            cv.notify_all();
        }
        //std::cout<<"creator is over\n";
        return;
    //std::cout << "[pool] createCon" << std::endl;
    }


    /**
     * 具体实现步骤
     * 线程每隔inspectIntervalSec后开始检查
     * 先判断当前连接数是否大于初始连接数，如果小于等于，continue
     * 如果大于，执行下步操作：
     * 1.空闲超时检测
     *  循环查看队首(时间戳最小的) 判断是否大于maxIdleSec
     * 如果大于，出队，销毁掉；否则退出循环  当个数达到初始连接数直接返回
     * 
     * 2.放入检查数组
     * 取空闲队列中剩下的一半，解锁 
     * 
     * 3.执行PING操作
     * 当连接没有超时时，析构归还。  当连接超时时，销毁当前连接，并把剩下的连接全部归还到空闲队列中
     * (并且要通知消费者[析构自带])
     * 如果池子准备结束，也应该把剩下的连接全部归还到空闲队列中
     */
    void RedisConnectionPool::inspectCon()
    {
        while(run)
        {
             std::this_thread::sleep_for(inspectIntervalSec);
            // std::cout<<"aaaaaa\n";
            if(!run) return; 

            {
                std::lock_guard<std::mutex>lock(mtx);
                //出队检查超时,run置为0立马停手
              //  std::cout<<"now idle:"<<idleCons.size()<<"\n";
                while(run&&!idleCons.empty()&&curentSize>initSize)
                {
                    

                    /* front是引用返回
                    pop() 会销毁队首元素，于是 con 当场变成悬垂引用（dangling reference）。
                    之后任何一次 con-> 都是 UB。而且这种 bug 特别阴险：
                    空壳的 unique_ptr 析构时 deleter 拿到 nullptr 什么都不做，所以不崩溃、不报错，
                    只是你拿到的指针指向一块已经被 redisFree 掉的内存——偶发段错误，或者更糟，读到别人复用的脏数据
                    必须在 pop 之前把资源摘走*/
                    // auto& con=idleCons.front();
                    // idleCons.pop();

                    if(std::chrono::steady_clock::now()-idleCons.front()->tp>=maxIdleSec)
                    {
                        
                        auto con=std::move(idleCons.front());
                         //销毁空指针
                        idleCons.pop(); 
                        //con.release()->freeConnection();  仍然会被归还
                        auto p_con=con.release();
                        p_con->freeConnection();
                         curentSize--;
                     //    std::cout<<"[inspector]:"<<curentSize<<"\n";
                       
                    }
                    else break;
                    
                }  
             //   std::cout<<"after idle:"<<idleCons.size()<<"\n";
                //对剩下的一半发PING包
                int half=idleCons.size()/2;
                
                for(int i=0;i<half;i++)
                {
                    if(!run) //全部归还
                    {
                        while(!checkCons.empty())
                        {
                            //析构函数会加锁！
                            returnCon(std::move(checkCons.back()));
                            checkCons.pop_back();
                        }
                        return;
                    }
                    checkCons.emplace_back(std::move(idleCons.front()));
                    idleCons.pop();
                }
               // std::cout<<"ping size:"<<checkCons.size()<<"\n";
            }
            //释放锁，执行PING命令
             
            bool flag=0;
            for(int i=0;i<checkCons.size();i++)
            {
                auto u_con=std::move(checkCons[i]);
                if(!u_con) continue;
                //策略:一个连接超时,则销毁该连接，并把剩下的连接全部归还
                // 如果不再运行，也归还全部连接
                if(flag||!run)
                {
                    {
                        std::lock_guard<std::mutex>lock(mtx);
                        returnCon(std::move(u_con));
                    }
                    cv.notify_all();
                    continue;
                }
                if(!u_con->Ping())
                {
                    flag=1;
                    auto p_con=u_con.release();
                    p_con->freeConnection();
                    {
                        std::lock_guard<std::mutex>lock(mtx);
                        curentSize--;
                    }
                    continue;
                }
                //探活通过:直接 returnCon 还回池子(不走删除器,这些不是借出去的连接)
                {
                    std::lock_guard<std::mutex>lock(mtx);
                    returnCon(std::move(u_con));
                }
                cv.notify_all();
            }
            //空指针清空
            checkCons.clear();
        }
           
    //std::cout << "[pool] inspectCon" << std::endl;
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

        curentSize=0;
        return true;
    } 

    
    RedisConnectionPool::RedisConnectionPool()
    {
   // std::cout << "[pool] RedisConnectionPool" << std::endl;
    }

    RedisConnectionPool::~RedisConnectionPool()
    {
        run=0;
        cv.notify_all();
        //等待回收连接池线程资源
        threads[0].join();
       // std::cout<<"creator is killed\n";
        threads[1].join();
        //std::cout<<"inspector is killed\n";
         
        //等待，保证业务线程能归还连接(谓词已为真则立即返回)
        {
            std::unique_lock<std::mutex>lock(mtx);
            cv.wait_for(lock,connectTimeoutMs,[this](){return curentSize==idleCons.size();});
        }
        
        //释放连接资源
        while(!idleCons.empty())
        {
            auto u_con=std::move(idleCons.front());
            idleCons.pop();
            //u_con->freeConnection();  con即便是把connection释放了，析构时也会调用删除器嘛
            //但是置不了空，是个垃圾值耶
            auto p_con=u_con.release();
            p_con->freeConnection();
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
        if(!initCon())
        {
            std::cerr<<"[pool] initCon failed, creator thread will retry\n";
        }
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
   // std::cout << "[pool] start" << std::endl;
    }