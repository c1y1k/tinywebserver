#ifndef WEBSERVER_H
#define WEBSERVER_H

#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <stdio.h>
#include <unistd.h>
#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <cassert>
#include <sys/epoll.h>
#include <signal.h>
#include <deque>

#include "./threadpool/threadpool.h"
#include "./http/http_conn.h"
#include "./timer/time_wheel_timer.h"
#include "./subreactor/subreactor.h"

const int MAX_FD = 65536;           // 最大文件描述符
const int MAX_EVENT_NUMBER = 10000; // 最大事件数
const int TIMESLOT = 5;             // 最小超时单位（秒）
const int TIMEOUT = 3 * TIMESLOT;   // 连接超时秒数

class WebServer
{
public:
    WebServer();
    ~WebServer();

    void init(int port, string user, string passWord, string databaseName,
              int log_write, int sqlverify, int opt_linger, int trigmode, int sql_num,
              int thread_num, int close_log, int actor_model);

    void thread_pool();
    void sql_pool();
    void log_write();
    void trig_mode();
    void eventListen();
    void eventLoop();

    //void timer(int connfd, struct sockaddr_in client_address);
    //bool dealclinetdata();
    //void dealwithread(int sockfd);
    //void dealwithwrite(int sockfd);
    void tick();

    //运行子线程
    void start_reactors();

    //static void timer_callback(client_data *user_data);

public:
    // 基础
    int m_port;
    char *m_root;
    int m_log_write;
    int m_close_log;
    int m_actormodel;

    int m_pipefd[2];        // 保留字段但不再使用（为了兼容析构，初始化为-1）
    int m_epollfd;
    http_conn *users;

    // 数据库相关
    connection_pool *m_connPool;
    string m_user;          // 登陆数据库用户名
    string m_passWord;      // 登陆数据库密码
    string m_databaseName;  // 使用数据库名
    int m_sql_num;
    int m_SQLVerify;

    // 线程池相关
    threadpool<http_conn> *m_pool;
    int m_thread_num;

    // epoll_event相关
    epoll_event events[MAX_EVENT_NUMBER];

    int m_listenfd;
    int m_OPT_LINGER;
    int m_TRIGMode;
    int m_LISTENTrigmode;
    int m_CONNTrigmode;

    /*
    // 定时器相关
    client_data *users_timer;
    time_wheel m_timer_wheel;
    */

    //子reactor相关
    std::deque<SubReactor> m_subreactors;
    int m_reactor_num;
};

#endif
