//g++ client.cpp src/RedisConnection.cpp src/RedisConnectionPool.cpp src/RedisDAO.cpp
#include<iostream>
#include<stdio.h>
#include<nlohmann/json.hpp>
#include"include/RedisConnection.h"
#include"include/RedisConnectionPool.h"
#include"include/RedisDAO.h"
using json = nlohmann::json;
using namespace std;

void testpool()
{
    try
   {
      //创建连接池实例
      RedisConnectionPool& rpool=RedisConnectionPool::getInstance();
      //初始化并启动连接池
      rpool.start("config/redis_pool_json");
      
      //模拟多线程获取连接执行任务
      //五十个线程执行40次增删改查
      for(int i=0;i<50;i++)
      {
          thread t([&](){
            int j=1;
            while(j<=10)
            {   
                auto con=rpool.acquireCon();
                if(con!=nullptr)
                {
                    RedisDAO dao(*con.get());
                    dao.Set("hello","world");
                    string m;
                    dao.Get("hello",m);
                    dao.Del("hello");
                    dao.ExistsKey("hello");
                    i++;
                }

            }

          });
          t.detach();
      }

   }
   catch(const std::exception& e)
        {
            std::cerr <<"error fuction:"<< e.what() << '\n';
        }
}


void testnopool()
{
     try
   {
      //模拟多线程获取连接执行任务
      //五十个线程执行40次增删改查
      for(int i=0;i<50;i++)
      {
          thread t([&](){
            int j=1;
            while(j<=10)
            {   
                //创造连接
                RedisConnection con;
                RedisDAO dao(con);
                dao.Set("hello","world");
                string m;
                dao.Get("hello",m);
                dao.Del("hello");
                dao.ExistsKey("hello");
            }

          });
          t.detach();
      }

   }
   catch(const std::exception& e)
        {
            std::cerr <<"error fuction:"<< e.what() << '\n';
        }
}

int main(int argc, const char *argv[])
{
#if 0
    json j = {{"hello", "world"}, {"port", 6379}};
    std::cout << j.dump(4) << std::endl;
#endif

    auto before=std::chrono::steady_clock::time_point();
   
    testpool();
    auto after=std::chrono::steady_clock::time_point();
    cout<<(after-before).count()<<endl;
    return 0;    
}