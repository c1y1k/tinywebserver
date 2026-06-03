#include "webserver.h"

volatile sig_atomic_t stop_flag = 0;
static sigset_t s_signal_mask;

void sig_handler(int) {
    stop_flag = 1;
}

// ========== 工具函数 ==========
static void setnonblocking(int fd) {
    int old_option = fcntl(fd, F_GETFL);
    int new_option = old_option | O_NONBLOCK;
    fcntl(fd, F_SETFL, new_option);
}

static void show_error(int connfd, const char *info) {
    send(connfd, info, strlen(info), 0);
    close(connfd);
}

// ========== 构造函数与析构函数 ==========
WebServer::WebServer()
    : m_reactor_num(1), m_epollfd(-1)
{
    users = new http_conn[MAX_FD];

    char server_path[200];
    getcwd(server_path, 200);
    char root[6] = "/root";
    m_root = (char *)malloc(strlen(server_path) + strlen(root) + 1);
    strcpy(m_root, server_path);
    strcat(m_root, root);

    m_pipefd[0] = m_pipefd[1] = -1;

    long nproc = sysconf(_SC_NPROCESSORS_ONLN);
    if (nproc > 0) {
        // ★ 避免 CPU 过度订阅：reactor 线程数不超过物理核数的一半
        //   留下足够的核给工作线程池和主线程
        int cpu_count = static_cast<int>(nproc);
        // ★ 保守策略：reactor 数 ≤ max(1, ceil(cpu_count/2))
        //   8 核 → 最多 4 个 reactor
        m_reactor_num = (cpu_count + 1) / 2;
        if (m_reactor_num > 4) {
            m_reactor_num = 4;
        }
    }
    printf("m_reactor_num=%d (nproc=%ld)\n", m_reactor_num, nproc);

    // ★ 在创建任何子线程前阻塞 SIGTERM/SIGINT，子线程将继承该信号屏蔽字，
    //   确保只有主线程的 sigtimedwait 能收到这些信号。
    sigemptyset(&s_signal_mask);
    sigaddset(&s_signal_mask, SIGTERM);
    sigaddset(&s_signal_mask, SIGINT);
    pthread_sigmask(SIG_BLOCK, &s_signal_mask, nullptr);
}

WebServer::~WebServer() {
    // 先停止所有 SubReactor 事件循环线程
    for (auto &sr : m_subreactors) {
        sr.stop();
    }
    m_subreactors.clear();

    // 停止线程池（join 所有工作线程）
    if (m_pool) {
        m_pool->shutdown();
        delete m_pool;
        m_pool = nullptr;
    }

    if (m_epollfd != -1) close(m_epollfd);
    if (m_listenfd >= 0) close(m_listenfd);
    if (m_pipefd[0] != -1) close(m_pipefd[0]);
    if (m_pipefd[1] != -1) close(m_pipefd[1]);
    delete[] users;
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

    // ★ 二次约束：reactor 数不能超过工作线程数的一半（留一半给工作线程）
    if (m_reactor_num > m_thread_num / 2) {
        m_reactor_num = (m_thread_num / 2 > 0) ? m_thread_num / 2 : 1;
    }
    if (m_reactor_num < 1) {
        m_reactor_num = 1;
    }
    printf("final m_reactor_num=%d, m_thread_num=%d\n", m_reactor_num, m_thread_num);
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

    setnonblocking(m_listenfd);

    // SIGPIPE 使用 signal 方式忽略（所有线程共享此设置）
    signal(SIGPIPE, SIG_IGN);

    // ★ SIGTERM/SIGINT 已被 pthread_sigmask 阻塞，此处注册信号处理函数
    //   仅在未阻塞时生效，此处注册以备 sigtimedwait 捕获后处理。
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = sig_handler;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGTERM, &sa, nullptr);
    sigaction(SIGINT, &sa, nullptr);
}

void WebServer::start_reactors() {
    for (int i = 0; i < m_reactor_num; ++i) 
    {
        m_subreactors.emplace_back(i, this);
    }
    for (size_t i = 0; i < m_subreactors.size(); ++i) {
        m_subreactors[i].start();
    }
}

void WebServer::eventLoop() {
    int next = 0;

    m_epollfd = epoll_create(1);
    assert(m_epollfd >= 0);

    epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.data.fd = m_listenfd;
    ev.events = EPOLLIN;
    epoll_ctl(m_epollfd, EPOLL_CTL_ADD, m_listenfd, &ev);

    epoll_event events[16];
    while (!stop_flag) {
        // ★ 检查是否有信号待处理（非阻塞）
        int sig = 0;
        struct timespec ts = {0, 0};
        sig = sigtimedwait(&s_signal_mask, NULL, &ts);
        if (sig == SIGTERM || sig == SIGINT) {
            // 收到终止信号，设置标志并退出循环
            stop_flag = 1;
            break;
        }

        int num = epoll_wait(m_epollfd, events, 30, 500);
        if (num < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (num == 0) continue;

        for (int i = 0; i < num; ++i) {
            if (events[i].data.fd == m_listenfd) {
                struct sockaddr_in client_addr;
                socklen_t len = sizeof(client_addr);
                int connfd = accept(m_listenfd, (struct sockaddr*)&client_addr, &len);
                if (connfd < 0) {
                    if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                    continue;
                }
                if (http_conn::m_user_count >= MAX_FD) {
                    close(connfd);
                    continue;
                }
                m_subreactors[next].add_connection(connfd, client_addr);
                next = (next + 1) % m_reactor_num;
            }
        }
    }

    // 退出 eventLoop 后，主动通知各 SubReactor 停止
    for (auto &sr : m_subreactors) {
        sr.stop();
    }
}

void WebServer::tick() {
    // 每个 SubReactor 在 event_loop 中自行调用 m_timer_wheel.tick()
}
