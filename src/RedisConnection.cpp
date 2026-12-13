#include "../include/RedisConnection.h"

#include <cstdio>
#include <cstring>

static void LogErr(const char* where, const char* msg)
{
    fprintf(stderr, "[RedisConnection][%s] %s\n", where, msg);
}

// ============================================================
// 初始化 / 销毁
// ============================================================

bool RedisConnection::initConnection(const std::string& host, uint16_t port,
                                     const std::string& passWd, std::chrono::milliseconds connectTimeoutMs)
{
    // 重复初始化：先把旧连接放掉，别泄漏
    if (m_ctx != nullptr)
    {
        redisFree(m_ctx);
        m_ctx = nullptr;
    }

    struct timeval tv;
    auto sec=std::chrono::duration_cast<std::chrono::seconds>(connectTimeoutMs);
    auto usec=std::chrono::duration_cast<std::chrono::microseconds>(connectTimeoutMs-sec);

    tv.tv_sec  = static_cast<long>(sec.count());
    tv.tv_usec = static_cast<long>(usec.count());

    // 1. 建 TCP，带连接超时
    //    换成不带超时的 redisConnect，服务端半死不活时这里会永远卡住
    redisContext* ctx = redisConnectWithTimeout(host.c_str(), port, tv);
    if (ctx == nullptr)
    {
        LogErr("initConnection", "redisConnectWithTimeout 返回空，内存分配失败");
        return false;
    }

    if (ctx->err)
    {
        char buf[512];
        snprintf(buf, sizeof(buf),
                 "连接 %s:%d 失败 err=%d errstr=%s",
                 host.c_str(), port, ctx->err, ctx->errstr);
        LogErr("initConnection", buf);
        redisFree(ctx);
        return false;
    }

    // 2. 设读写超时
    //    hiredis 默认读写不超时（永久阻塞）：服务端收下命令却不回话时，
    //    线程会一直挂在后面的命令上。这里沿用同一个超时值
    redisSetTimeout(ctx, tv);

    // 3. AUTH
    //    密码为空说明服务端没配 requirepass，这时发 AUTH 反而会被拒绝
    if (!passWd.empty())
    {
        redisReply* reply = (redisReply*)redisCommand(ctx, "AUTH %b",
                                                     passWd.data(), passWd.size());
        if (reply == nullptr)
        {
            char buf[512];
            snprintf(buf, sizeof(buf),
                     "AUTH 发送失败 err=%d errstr=%s", ctx->err, ctx->errstr);
            LogErr("initConnection", buf);
            redisFree(ctx);
            return false;
        }

        bool ok = (reply->type == REDIS_REPLY_STATUS);    // 成功回 +OK
        if (!ok)
        {
            char buf[512];
            snprintf(buf, sizeof(buf), "AUTH 被拒绝 %s",
                     reply->str ? reply->str : "(null)");
            LogErr("initConnection", buf);
        }
        freeReplyObject(reply);

        if (!ok)
        {
            redisFree(ctx);
            return false;
        }
    }

    // 全部成功才落到成员上：中间任何一步失败都不会留下半条连接
    m_ctx = ctx;
    tp = std::chrono::steady_clock::now();
    return true;
}

RedisConnection::~RedisConnection()
{
    if (m_ctx != nullptr)
    {
        redisFree(m_ctx);
        m_ctx = nullptr;
    }
}


RedisConnection::RedisConnection(const std::string& host, uint16_t port,
                        const std::string& passWd, std::chrono::milliseconds connectTimeoutMs)
{
    initConnection(host,port,passWd,connectTimeoutMs);
}
      
void RedisConnection::freeConnection()
{
    redisFree(this->m_ctx);
    this->m_ctx=nullptr;
    delete this;
}

// ============================================================
// 时间戳
// ============================================================

void RedisConnection::setTimeStamp()
{
    this->tp = std::chrono::steady_clock::now();
}


// ============================================================
// 探活
// ============================================================

bool RedisConnection::Ping(std::chrono::milliseconds timeout)
{
    if (m_ctx == nullptr)
    {
        LogErr("Ping", "连接的 m_ctx 为空");
        return false;
    }

    // 超时在 hiredis 里是连接级设置(存在 ctx 的 command_timeout 上)，
    // 对所有同步命令都生效。探活要短超时——这条连接可能已经半死，
    // 用默认值会把巡检线程拖住。所以先存旧值，探完还原，
    // 否则下一个借到它的人，全部命令都按 ping 的超时走。
    struct timeval saved;
    bool hadSaved = (m_ctx->command_timeout != nullptr);
    if (hadSaved)
        saved = *m_ctx->command_timeout;

    struct timeval tv;
    tv.tv_sec  = static_cast<long>(timeout.count() / 1000);
    tv.tv_usec = static_cast<long>((timeout.count() % 1000) * 1000);
    redisSetTimeout(m_ctx, tv);

    redisReply* reply = static_cast<redisReply*>(redisCommand(m_ctx, "PING"));

    bool ok = (reply != nullptr &&
               reply->type == REDIS_REPLY_STATUS &&
               reply->str != nullptr &&
               std::strcmp(reply->str, "PONG") == 0);

    if (reply != nullptr)
    {
        // 链路是通的，把超时还回去，别污染下一个使用者
        if (hadSaved)
            redisSetTimeout(m_ctx, saved);
        freeReplyObject(reply);
    }
    else
    {
        // 走到这里说明连接已经废了：EOF / IO 错误 / 超时。
        // 此时不还原超时——setsockopt 在死 socket 上会失败，
        // 反而把 m_ctx->err/errstr 里更准确的原始错误冲掉
        char buf[512];
        snprintf(buf, sizeof(buf), "PING 失败 err=%d errstr=%s",
                 m_ctx->err, m_ctx->errstr);
        LogErr("Ping", buf);
    }

    return ok;
}
