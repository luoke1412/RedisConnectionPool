//g++ client.cpp src/RedisConnection.cpp src/RedisConnectionPool.cpp src/RedisDAO.cpp -std=c++17 -L/usr/local/lib -lhiredis -Wl,-rpath,/usr/local/lib
/**
 *
 *  g++ -std=c++17 -g -O0 -Wall -Wextra -pthread \
    -Iinclude -I. \
    client.cpp src/*.cpp \
    -L/usr/local/lib -lhiredis -Wl,-rpath,/usr/local/lib \
    -o client
    -fsanitize=address,undefined \
- -Wall -Wextra → 编译时先把糙的抓掉
- -g → 保留符号，崩了栈里是变量名不是地址
- -O0 → 行号准
- -pthread → 线程
- -fsanitize=address,undefined → 运行时抓越界
 * 
 */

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
      vector<thread>t;
      for(int i=0;i<16;i++)
      {
          t.emplace_back([&](){
            int j=1;
            while(j<=5)
            {   
                auto con=rpool.acquireCon();
                if(con!=nullptr)
                {
                    cout<<"action"<<endl;
                    RedisDAO dao(*con.get());
                    dao.Set("hello","world");
                    string m;
                    dao.Get("hello",m);
                    dao.Del("hello");
                    dao.ExistsKey("hello");
                    i++;
                }
                j++;
            }

          });
          //t.detach();   线程池不要提前退出啊
      }
      for(auto&c:t)
      {
         c.join();
      }
   }
   catch(const std::exception& e)
        {
            std::cerr <<"error fuction:"<< e.what() << '\n';
        }
}


#if 0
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
                RedisConnection con();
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
#endif
int main(int argc, const char *argv[])
{
#if 0
    json j = {{"hello", "world"}, {"port", 6379}};
    std::cout << j.dump(4) << std::endl;
#endif

    //auto before=std::chrono::steady_clock::time_point();
   auto before=std::chrono::steady_clock::now();
    testpool();
    auto after=std::chrono::steady_clock::now();
    cout<<(after-before).count()<<endl;
    return 0;    
}