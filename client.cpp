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
g++ -std=c++17 -g -O0 -Wall -Wextra -pthread \
    -fsanitize=address,undefined \
    -Iinclude -I. client.cpp src/*.cpp \
    -L/usr/local/lib -lhiredis -Wl,-rpath,/usr/local/lib -o client_asan
 */

#include<iostream>
#include<stdio.h>
#include<nlohmann/json.hpp>
#include"include/RedisConnection.h"
#include"include/RedisConnectionPool.h"
#include"include/RedisDAO.h"
#include<unistd.h>
using json = nlohmann::json;
using namespace std;

atomic<int>ok{0},fail{0};  //计数
atomic<int>peek{0};
bool initcon(const std::string&path,string& host,string& passWd,uint16_t& port,chrono::milliseconds& connectTimeoutMs)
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
           connectTimeoutMs = std::chrono::milliseconds(cfg.at("timeout").at("connectTimeoutMs").get<int>());
           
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
        return true;
    } 

void testpool()   //3962533665
{
    try
   {
      //创建连接池实例
      RedisConnectionPool& rpool=RedisConnectionPool::getInstance();
      //初始化并启动连接池
      rpool.start("config/redis_pool_json");
      
      //模拟多线程获取连接执行任务
      //十六个线程执行20次增删改查
      vector<thread>t;
      for(int i=0;i<48;i++)
      {
          t.emplace_back([&](){
            int j=1;
             
            while(j<=100)
            {   
               auto con=rpool.acquireCon();
                if(con!=nullptr)
                {
                    //cout<<"action"<<endl;
                    RedisDAO dao(*con.get());
                    if (dao.Set("hello", "world")) ok++; else fail++;
                    string m;
                    if (dao.Get("hello",m)) ok++; else fail++;
                    if (dao.Set("hello","hhh")) ok++; else fail++;
                    if (dao.ExistsKey("hello")) ok++; else fail++;

                    if (dao.Set("hello", "world")) ok++; else fail++;
                    if (dao.Get("hello",m)) ok++; else fail++;
                    if (dao.Set("hello","hhh")) ok++; else fail++;
                    if (dao.ExistsKey("hello")) ok++; else fail++;
                    j++;
                }
                else
                {
                    cout<<"error"<<endl;
                }
              
            }
            
          });
          //t.detach();   线程池不要提前退出啊
         // sleep(1);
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


#if 1
void testnopool()  //4456867091
{
     try
   {
      //模拟多线程获取连接执行任务
      //十六个线程执行20次增删改查
      string host;string passWd;uint16_t port;chrono::milliseconds connectTimeoutMs;
      initcon("config/redis_pool_json",host,passWd,port,connectTimeoutMs);
      //cout<<host<<" "<<passWd<<" "<<port<<endl;
       vector<thread>t;
       
      for(int i=0;i<48;i++)
      {
          
          t.emplace_back([&](){
            int j=1;
            //创造连接
           
            while(j<=100)
            {   
                 RedisConnection con(host,port,passWd,connectTimeoutMs);
                if(con.m_ctx!=nullptr)
                {
                     RedisDAO dao(con);
                    if (dao.Set("hello", "world")) ok++; else fail++;
                    string m;
                    if (dao.Get("hello",m)) ok++; else fail++;
                    if (dao.Set("hello","hhh")) ok++; else fail++;
                    if (dao.ExistsKey("hello")) ok++; else fail++;

                    if (dao.Set("hello", "world")) ok++; else fail++;
                    if (dao.Get("hello",m)) ok++; else fail++;
                    if (dao.Set("hello","hhh")) ok++; else fail++;
                    if (dao.ExistsKey("hello")) ok++; else fail++;
                    j++;
                }
               
            }

          });
      }

      for(auto& i:t)
      {
        i.join();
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
    cout<<endl<<(after-before).count()<<endl;
    cout<<"ok="<<ok<<" fail="<<fail<<endl;
    // RedisConnectionPool& rpool=RedisConnectionPool::getInstance();
     //cout<<"最大并发量:"<<rpool.getpeek()<<endl;

    return 0;    
}