#ifndef SUBREACTOR_H
#define SUBREACTOR_H

#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
#include <fcntl.h>
#include <cassert>
#include <cstring>
#include <thread>
#include <mutex>
#include <queue>
#include <atomic>
#include <vector>
#include <set>

#include "../timer/time_wheel_timer.h"
#include "../http/http_conn.h"

class WebServer;   // 前向声明

class SubReactor {
public:
    SubReactor(int id, WebServer *server);
    ~SubReactor();
    void start();                                    // 启动事件循环线程
    void stop();                                     // ★ 主动通知事件循环退出
    void add_connection(int connfd, struct sockaddr_in addr); // 主线程调用，传递新连接
    void remove_pending_reactor_task(int sockfd);

private:

    void event_loop();                               // 子线程入口
    void handle_new_connections();                   // 处理待接收队列中的新连接
    void timer(int connfd, struct sockaddr_in addr); // 为新连接初始化 http_conn 和定时器
    void dealwithread(int sockfd);
    void dealwithwrite(int sockfd);
    static void timer_callback(client_data *data);   // 定时器到期回调

    int m_id;                                        // Reactor 编号
    WebServer *m_server;                             // 指向主服务器，用于访问共享资源(users[], 线程池等)
    int m_epollfd;                                   // 本 Reactor 的 epoll 实例
    int m_evfd;                                      // eventfd，用于主线程唤醒本 Reactor
    std::atomic<bool> m_running;                     // ★ 改为原子变量
    int m_close_log;

    int m_conn_trigmode;                             //客户端连接的触发模式：0=LT, 1=ET
    std::set<int> m_pending_reactor_tasks;           //当前提交任务

    // ⚠️ 声明顺序注意（C++ 按反向顺序析构）：
    //   users_timer  必须先于 m_timer_wheel 声明，
    //   这样 ~time_wheel() 执行时 users_timer 仍存活，
    //   避免析构时遍历 timer 链表访问到已销毁的 user_data。
    std::vector<client_data> users_timer;            // 本 Reactor 的连接上下文数组
    time_wheel m_timer_wheel;                        // 本 Reactor 的时间轮

    std::thread m_thread;                            // 事件循环线程

    // 时间轮辅助函数
    static void adjust_timer_wheel(time_wheel &wheel, client_data &client, int timeout);
    void deal_timer_wheel(time_wheel &wheel, client_data &client);

    // 连接分发队列
    std::mutex m_conn_mutex;
    std::queue<std::pair<int, sockaddr_in>> m_pending_conns;
};

#endif
