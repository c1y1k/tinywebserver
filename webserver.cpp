#include "webserver.h"

volatile sig_atomic_t stop_flag = 0;

void sig_handler(int) {
    stop_flag = 1;
}

// ========== 工具函数（替代原 Utils 类的部分功能） ==========
static void setnonblocking(int fd) {
    int old_option = fcntl(fd, F_GETFL);
    int new_option = old_option | O_NONBLOCK;
    fcntl(fd, F_SETFL, new_option);
}

/*
static void addfd(int epollfd, int fd, bool one_shot, int trigmode) {
    epoll_event event;
    memset(&event, 0, sizeof(event));
    event.data.fd = fd;
    event.events = EPOLLIN | EPOLLRDHUP;
    if (trigmode == 1) event.events |= EPOLLET;
    if (one_shot) event.events |= EPOLLONESHOT;
    epoll_ctl(epollfd, EPOLL_CTL_ADD, fd, &event);
    setnonblocking(fd);
}
*/

static void show_error(int connfd, const char *info) {
    send(connfd, info, strlen(info), 0);
    close(connfd);
}

// ========== 时间轮回调函数 ==========
/*
 * 定时器到期回调函数。
 * 调用 http_conn::close_conn() 彻底清理：
 *   - 从 epoll 事件表中删除 fd
 *   - close(fd)
 *   - m_user_count--
 *   - m_sockfd = -1
 * 这样保证 m_user_count 始终正确递减，不会因超时连接泄漏文件描述符槽位。
 */
/*
void WebServer::timer_callback(client_data *user_data) {
    if (!user_data || user_data->sockfd == -1) return;

    printf("[Timer] closing expired fd %d\n", user_data->sockfd);

    // 通过 http_conn::close_conn() 完成完整的清理流程
    if (user_data->conn) {
        user_data->conn->close_conn();
    } else {
        // 防御性降级
        epoll_ctl(user_data->epollfd, EPOLL_CTL_DEL, user_data->sockfd, 0);
        close(user_data->sockfd);
    }

    user_data->sockfd = -1;   // 标记已关闭
}
*/

// ========== 构造函数与析构函数 ==========
WebServer::WebServer() {
    users = new http_conn[MAX_FD];

    char server_path[200];
    getcwd(server_path, 200);
    char root[6] = "/root";
    m_root = (char *)malloc(strlen(server_path) + strlen(root) + 1);
    strcpy(m_root, server_path);
    strcat(m_root, root);

    //users_timer = new client_data[MAX_FD];

    // 初始化管道 fd 为无效值
    m_pipefd[0] = m_pipefd[1] = -1;

    /*
    //子reactor相关
    m_reactor_num = 3; // 可配置，或从 CPU 核数获取
    for (int i = 0; i < m_reactor_num; ++i) 
    {
        m_subreactors.emplace_back(i, this);
        //m_subreactors[i].start();
    }
    */
}

WebServer::~WebServer() {
    close(m_epollfd);
    close(m_listenfd);
    if (m_pipefd[0] != -1) close(m_pipefd[0]);
    if (m_pipefd[1] != -1) close(m_pipefd[1]);
    delete[] users;
    //delete[] users_timer;
    delete m_pool;
    free(m_root);
}

void WebServer::init(int port, string user, string passWord, string databaseName,
                     int log_write, int sqlverify, int opt_linger, int trigmode,
                     int sql_num, int thread_num, int close_log, int actor_model) {
    m_port = port;
    m_user = user;
    m_passWord = passWord;
    m_databaseName = databaseName;
    m_sql_num = sql_num;
    m_thread_num = thread_num;
    m_log_write = log_write;
    m_SQLVerify = sqlverify;
    m_OPT_LINGER = opt_linger;
    m_TRIGMode = trigmode;
    m_close_log = close_log;
    m_actormodel = actor_model;
    
    
    //子reactor相关
    m_reactor_num = 3; // 可配置，或从 CPU 核数获取
    for (int i = 0; i < m_reactor_num; ++i) 
    {
        m_subreactors.emplace_back(i, this);
        //m_subreactors[i].start();
    }
    
}

void WebServer::trig_mode() {
    if (0 == m_TRIGMode) {
        m_LISTENTrigmode = 0;
        m_CONNTrigmode = 0;
    } else if (1 == m_TRIGMode) {
        m_LISTENTrigmode = 0;
        m_CONNTrigmode = 1;
    } else if (2 == m_TRIGMode) {
        m_LISTENTrigmode = 1;
        m_CONNTrigmode = 0;
    } else if (3 == m_TRIGMode) {
        m_LISTENTrigmode = 1;
        m_CONNTrigmode = 1;
    }
}

void WebServer::log_write() {
    if (0 == m_close_log) {
        if (1 == m_log_write)
            Log::get_instance()->init("./ServerLog", m_close_log, 2000, 800000, 800);
        else
            Log::get_instance()->init("./ServerLog", m_close_log, 2000, 800000, 0);
    }
}

void WebServer::sql_pool() {
    m_connPool = connection_pool::GetInstance();
    m_connPool->init("localhost", m_user, m_passWord, m_databaseName, 3306, m_sql_num, m_close_log);

    if (0 == m_SQLVerify)
        users->initmysql_result(m_connPool);
    else if (1 == m_SQLVerify)
        users->initresultFile(m_connPool);
}

void WebServer::thread_pool() {
    m_pool = new threadpool<http_conn>(m_actormodel, m_connPool, m_thread_num);
}

void WebServer::eventListen() {
    m_listenfd = socket(PF_INET, SOCK_STREAM, 0);
    assert(m_listenfd >= 0);

    // 优雅关闭连接
    if (0 == m_OPT_LINGER) {
        struct linger tmp = {0, 1};
        setsockopt(m_listenfd, SOL_SOCKET, SO_LINGER, &tmp, sizeof(tmp));
    } else if (1 == m_OPT_LINGER) {
        struct linger tmp = {1, 1};
        setsockopt(m_listenfd, SOL_SOCKET, SO_LINGER, &tmp, sizeof(tmp));
    }

    int ret = 0;
    struct sockaddr_in address;
    bzero(&address, sizeof(address));
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_ANY);
    address.sin_port = htons(m_port);

    int flag = 1;
    setsockopt(m_listenfd, SOL_SOCKET, SO_REUSEADDR, &flag, sizeof(flag));
    ret = bind(m_listenfd, (struct sockaddr *)&address, sizeof(address));
    assert(ret >= 0);
    ret = listen(m_listenfd, 5);
    assert(ret >= 0);

    /*
    // epoll创建内核事件表
    m_epollfd = epoll_create(5);
    assert(m_epollfd != -1);

    addfd(m_epollfd, m_listenfd, false, m_LISTENTrigmode);
    http_conn::m_epollfd = m_epollfd;
    */

    // 不再使用管道和信号，忽略 SIGPIPE
    signal(SIGPIPE, SIG_IGN);

    signal(SIGTERM, sig_handler);
    signal(SIGINT, sig_handler);
}

/*
// ========== 时间轮定时器相关方法 ==========
void WebServer::timer(int connfd, struct sockaddr_in client_address) {
    users[connfd].init(connfd, client_address, m_root, m_SQLVerify, m_CONNTrigmode,
                       m_close_log, m_user, m_passWord, m_databaseName);

    // 初始化 client_data，并将 epollfd 和 http_conn 指针存入，方便回调使用
    users_timer[connfd].address = client_address;
    users_timer[connfd].sockfd = connfd;
    users_timer[connfd].epollfd = m_epollfd;
    users_timer[connfd].timer = nullptr;   // 稍后会被设置
    users_timer[connfd].conn = &users[connfd]; // 关联 http_conn，便于回调中彻底清理

    // 创建时间轮定时器，超时时间设为 TIMEOUT 秒
    tw_timer *timer = m_timer_wheel.add_timer(TIMEOUT);
    if (timer) {
        timer->user_data = &users_timer[connfd];
        timer->cb_func = timer_callback;   // 设置静态回调
        users_timer[connfd].timer = timer;
    }
}
*/

/*
// 重置连接超时（删除旧定时器，再添加新定时器）
static void adjust_timer_wheel(time_wheel &wheel, client_data &client, int timeout) {
    tw_timer *old = client.timer;
    if (old) {
        wheel.del_timer(old);
        // client.timer 已经在 del_timer 中被置为 nullptr，无需再次赋值
    }
    tw_timer *new_timer = wheel.add_timer(timeout);
    if (new_timer) {
        new_timer->user_data = &client;
        new_timer->cb_func = WebServer::timer_callback;
        client.timer = new_timer;
    }
}

// 处理过期连接（删除定时器并关闭 socket）
static void deal_timer_wheel(time_wheel &wheel, client_data &client) {
    tw_timer *timer = client.timer;
    if (timer) {
        if (client.sockfd != -1) {   // 防止重复关闭
            timer->cb_func(&client);
        }
        wheel.del_timer(timer);
        // client.timer 已经在 del_timer 中被置为 nullptr
    }
}
*/

/*
// ========== 事件处理函数 ==========
bool WebServer::dealclinetdata() {
    struct sockaddr_in client_address;
    socklen_t client_addrlength = sizeof(client_address);
    if (0 == m_LISTENTrigmode) {
        int connfd = accept(m_listenfd, (struct sockaddr *)&client_address, &client_addrlength);
        if (connfd < 0) {
            LOG_ERROR("%s:errno is:%d", "accept error", errno);
            return false;
        }
        if (http_conn::m_user_count >= MAX_FD) {
            show_error(connfd, "Internal server busy");
            LOG_ERROR("%s", "Internal server busy");
            return false;
        }
        timer(connfd, client_address);
    } else {
        while (1) {
            int connfd = accept(m_listenfd, (struct sockaddr *)&client_address, &client_addrlength);
            if (connfd < 0) {
                LOG_ERROR("%s:errno is:%d", "accept error", errno);
                break;
            }
            if (http_conn::m_user_count >= MAX_FD) {
                show_error(connfd, "Internal server busy");
                LOG_ERROR("%s", "Internal server busy");
                break;
            }
            timer(connfd, client_address);
        }
        return false;
    }
    return true;
}
*/

/*
void WebServer::dealwithread(int sockfd) {
    tw_timer *timer = users_timer[sockfd].timer;

    if (1 == m_actormodel) {
        // Reactor
        if (timer) {
            adjust_timer_wheel(m_timer_wheel, users_timer[sockfd], TIMEOUT);
        }
        m_pool->append(users + sockfd, 0);

        while (true) {
            if (1 == users[sockfd].improv) {
                if (1 == users[sockfd].timer_flag) {
                    deal_timer_wheel(m_timer_wheel, users_timer[sockfd]);
                    users[sockfd].timer_flag = 0;
                }
                users[sockfd].improv = 0;
                break;
            }
        }
    } else {
        // Proactor
        if (users[sockfd].read_once()) {
            LOG_INFO("deal with the client(%s)", inet_ntoa(users[sockfd].get_address()->sin_addr));
            m_pool->append_p(users + sockfd);
            if (timer) {
                adjust_timer_wheel(m_timer_wheel, users_timer[sockfd], TIMEOUT);
            }
        } else {
            deal_timer_wheel(m_timer_wheel, users_timer[sockfd]);
        }
    }
}

void WebServer::dealwithwrite(int sockfd) {
    tw_timer *timer = users_timer[sockfd].timer;

    if (1 == m_actormodel) {
        if (timer) {
            adjust_timer_wheel(m_timer_wheel, users_timer[sockfd], TIMEOUT);
        }
        m_pool->append(users + sockfd, 1);

        while (true) {
            if (1 == users[sockfd].improv) {
                if (1 == users[sockfd].timer_flag) {
                    deal_timer_wheel(m_timer_wheel, users_timer[sockfd]);
                    users[sockfd].timer_flag = 0;
                }
                users[sockfd].improv = 0;
                break;
            }
        }
    } else {
        if (users[sockfd].write()) {
            LOG_INFO("send data to the client(%s)", inet_ntoa(users[sockfd].get_address()->sin_addr));
            if (timer) {
                adjust_timer_wheel(m_timer_wheel, users_timer[sockfd], TIMEOUT);
            }
        } else {
            deal_timer_wheel(m_timer_wheel, users_timer[sockfd]);
        }
    }
}
*/

void WebServer::start_reactors() {
    for (size_t i = 0; i < m_subreactors.size(); ++i) {
        //printf("want to start subreactors %d\n",i);
        m_subreactors[i].start();
    }
}

// ========== 事件循环 ==========
void WebServer::eventLoop() {
    int next = 0;
    //printf("[Main] eventLoop started, listenfd=%d\n", m_listenfd);
    while (!stop_flag) {
        struct sockaddr_in client_addr;
        socklen_t len = sizeof(client_addr);
        int connfd = accept(m_listenfd, (struct sockaddr*)&client_addr, &len);
        if (connfd < 0) {
            if (errno == EINTR) {
                //printf("[Main] accept interrupted by signal\n");
                continue;
            }
            // 其他错误（如 EBADF）则退出
            //printf("[Main] accept error: %s (errno=%d)\n", strerror(errno), errno);
            break;
        }
        //printf("[Main] accepted fd %d, dispatching to reactor %d\n", connfd, next);
        if (http_conn::m_user_count >= MAX_FD) {
            close(connfd);
            continue;
        }
        //printf("add_connection(%d, client_addr)\n",connfd);
        m_subreactors[next].add_connection(connfd, client_addr);
        next = (next + 1) % m_reactor_num;
    }
    //printf("[Main] eventLoop exited.\n");
}
