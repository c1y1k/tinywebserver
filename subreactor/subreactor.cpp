#include "subreactor.h"
#include "../webserver.h"
#include <cstring>

// 构造函数
SubReactor::SubReactor(int id, WebServer *server)
    : m_id(id), m_server(server), m_running(true), m_close_log(server->m_close_log)
{
    m_epollfd = epoll_create(5);
    assert(m_epollfd >= 0);

    m_evfd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    assert(m_evfd >= 0);

    // 将 eventfd 加入 epoll，用于接收主线程的新连接通知
    epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.data.fd = m_evfd;
    ev.events = EPOLLIN | EPOLLET;
    epoll_ctl(m_epollfd, EPOLL_CTL_ADD, m_evfd, &ev);

    // ★ 创建 completion eventfd 用于 worker → reactor 通知
    m_completion_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    assert(m_completion_fd >= 0);
    memset(&ev, 0, sizeof(ev));
    ev.data.fd = m_completion_fd;
    ev.events = EPOLLIN | EPOLLET;
    epoll_ctl(m_epollfd, EPOLL_CTL_ADD, m_completion_fd, &ev);

    m_timerfd = -1;

    // 为 client_data 数组分配空间并初始化
    users_timer.resize(MAX_FD);
    for (int i = 0; i < MAX_FD; ++i) {
        users_timer[i].sockfd = -1;
        users_timer[i].timer = nullptr;
        users_timer[i].conn = nullptr;
    }

    // 从 WebServer 获取客户端连接触发模式
    m_conn_trigmode = server->m_CONNTrigmode;
}

// ★ 析构函数 — 如果线程还在运行则 join（stop() 应已提前调用）
SubReactor::~SubReactor() {
    if (m_thread.joinable()) {
        m_thread.detach();
    }
    if (m_timerfd >= 0)
    {
        epoll_ctl(m_epollfd, EPOLL_CTL_DEL, m_timerfd, nullptr);
        close(m_timerfd);
        m_timerfd = -1;
    }
    close(m_epollfd);
    close(m_evfd);
    if (m_completion_fd >= 0) close(m_completion_fd);
}

// 启动事件循环线程
void SubReactor::start() {
    m_thread = std::thread(&SubReactor::event_loop, this);
}

// ★ 通知事件循环退出并等待线程结束
void SubReactor::stop() {
    m_running = false;
    // 写入 eventfd 以唤醒可能阻塞在 epoll_wait 中的线程
    uint64_t one = 1;
    write(m_evfd, &one, sizeof(one));
    write(m_completion_fd, &one, sizeof(one)); // 也唤醒 completion fd
    if (m_thread.joinable()) {
        m_thread.join();
    }
}

/**
 * init_timerfd()
 * 
 * 创建并注册 timerfd，用于在事件循环中按固定周期驱动时间轮 tick。
 */
void SubReactor::init_timerfd()
{
    m_timerfd = timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK);
    if (m_timerfd < 0)
    {
        perror("timerfd_create");
        abort();
    }

    struct itimerspec ts;
    ts.it_interval.tv_sec  = 1;
    ts.it_interval.tv_nsec = 0;
    ts.it_value = ts.it_interval;

    if (timerfd_settime(m_timerfd, 0, &ts, nullptr) < 0)
    {
        perror("timerfd_settime");
        close(m_timerfd);
        abort();
    }

    struct epoll_event ev;
    ev.events  = EPOLLIN;
    ev.data.fd = m_timerfd;
    if (epoll_ctl(m_epollfd, EPOLL_CTL_ADD, m_timerfd, &ev) < 0)
    {
        perror("epoll_ctl timerfd");
        close(m_timerfd);
        abort();
    }
}

// 为新连接初始化 http_conn 并添加定时器
void SubReactor::timer(int connfd, struct sockaddr_in client_address) {
    m_server->users[connfd].init(connfd, client_address, m_server->m_root,
                                 m_server->m_SQLVerify, m_server->m_CONNTrigmode,
                                 m_server->m_close_log, m_server->m_user,
                                 m_server->m_passWord, m_server->m_databaseName, m_epollfd);

    // ★ 设置 reactor 指针，使 worker 可以回调通知
    m_server->users[connfd].m_reactor = this;

    users_timer[connfd].address = client_address;
    users_timer[connfd].sockfd = connfd;
    users_timer[connfd].epollfd = m_epollfd;
    users_timer[connfd].timer = nullptr;
    users_timer[connfd].conn = &m_server->users[connfd];
    users_timer[connfd].reactor_id = m_id;
    users_timer[connfd].reactor_ptr = nullptr;  // ★ 不再需要从 timer_callback 访问 reactor

    tw_timer *timer = m_timer_wheel.add_timer(TIMEOUT);
    if (timer) {
        timer->user_data = &users_timer[connfd];
        timer->cb_func = SubReactor::timer_callback;
        users_timer[connfd].timer = timer;
    }
}


// 定时器到期回调
void SubReactor::timer_callback(client_data *user_data) {
    if (!user_data || user_data->sockfd == -1) return;

    int fd = user_data->sockfd;

    if (user_data->conn) {
        user_data->conn->close_conn();
    } else {
        epoll_ctl(user_data->epollfd, EPOLL_CTL_DEL, fd, 0);
        close(fd);
    }
    user_data->sockfd = -1;
}

// 调整定时器（删除旧节点，添加新节点）
void SubReactor::adjust_timer_wheel(time_wheel &wheel, client_data &client, int timeout) {
    tw_timer *old = client.timer;
    if (old) {
        wheel.del_timer(old);
    }
    tw_timer *new_timer = wheel.add_timer(timeout);
    if (new_timer) {
        new_timer->user_data = &client;
        new_timer->cb_func = SubReactor::timer_callback;
        client.timer = new_timer;
    }
}

// ★ 删除定时器并关闭连接
void SubReactor::deal_timer_wheel(time_wheel &wheel, client_data &client) {
    int fd = client.sockfd;

    tw_timer *timer = client.timer;
    if (timer) {
        if (fd != -1) {
            timer->cb_func(&client);        // → timer_callback → close_conn
        }
        wheel.del_timer(timer);             // client.timer 已在 del_timer 中被置 nullptr
    } else if (fd != -1) {
        if (client.conn) {
            client.conn->close_conn();
        } else {
            epoll_ctl(client.epollfd, EPOLL_CTL_DEL, fd, 0);
            close(fd);
        }
        client.sockfd = -1;
    }
}

//获取新连接
void SubReactor::handle_new_connections() {
    uint64_t buf;
    while (read(m_evfd, &buf, sizeof(buf)) > 0) {
    }

    std::queue<std::pair<int, sockaddr_in>> temp_queue;
    {
        std::lock_guard<std::mutex> lock(m_conn_mutex);
        temp_queue.swap(m_pending_conns);
    }

    while (!temp_queue.empty()) {
        auto conn_info = temp_queue.front();
        int connfd = conn_info.first;
        sockaddr_in addr = conn_info.second;
        temp_queue.pop();

        timer(connfd, addr);
    }
}

// ★ worker → reactor 完成通知
void SubReactor::notify_completion(int fd, int timer_flag) {
    CompletionItem item;
    item.fd = fd;
    item.timer_flag = timer_flag;
    {
        std::lock_guard<std::mutex> lock(m_completion_mutex);
        m_completion_queue.push(item);
    }
    uint64_t one = 1;
    write(m_completion_fd, &one, sizeof(one));
}

// ★ 处理 worker 完成的请求（由 m_completion_fd 就绪时调用）
void SubReactor::handle_completions() {
    // 清空 eventfd 计数器
    uint64_t buf;
    while (read(m_completion_fd, &buf, sizeof(buf)) > 0) {
    }

    // 取出所有完成条目
    std::queue<CompletionItem> temp_queue;
    {
        std::lock_guard<std::mutex> lock(m_completion_mutex);
        temp_queue.swap(m_completion_queue);
    }

    while (!temp_queue.empty()) {
        CompletionItem item = temp_queue.front();
        temp_queue.pop();

        int fd = item.fd;
        if (fd < 0 || fd >= MAX_FD) continue;

        // ★ timer_flag 含义（Reactor 模式）：
        //   0 = 正常完成：worker 已通过 modfd() 注册了下一个事件（EPOLLOUT 或 EPOLLIN），
        //       reactor 只需等待 epoll 的下一次通知即可。
        //   1 = 需要关闭连接：worker 报告错误，调用 deal_timer_wheel 清理。
        if (item.timer_flag == 1) {
            deal_timer_wheel(m_timer_wheel, users_timer[fd]);
        }
        // timer_flag == 0：正常完成，无需额外操作。
        // EPOLLONESHOT 保护 fd 不会被重复调度，worker 已通过 modfd() 重新注册。
    }
}

// 处理读事件
void SubReactor::dealwithread(int sockfd) {
    tw_timer *timer = users_timer[sockfd].timer;

    if (1 == m_server->m_actormodel) {
        // ★ Reactor 模型：reactor 读数据，worker 处理，worker 通知完成
        if (timer) adjust_timer_wheel(m_timer_wheel, users_timer[sockfd], TIMEOUT);
        if (!m_server->m_pool->append(m_server->users + sockfd, 0)) {
            deal_timer_wheel(m_timer_wheel, users_timer[sockfd]);
        }
        // EPOLLONESHOT 确保此 fd 在处理完成前不会再次触发
        return;
    } 
    // ★ Proactor 模型：reactor 读数据，worker process()，reactor 写数据
    if (m_server->users[sockfd].read_once()) {
        m_server->m_pool->append_p(m_server->users + sockfd);
        if (timer) adjust_timer_wheel(m_timer_wheel, users_timer[sockfd], TIMEOUT);
    } else {
        deal_timer_wheel(m_timer_wheel, users_timer[sockfd]);
    }
}

// 处理写事件
void SubReactor::dealwithwrite(int sockfd) {
    tw_timer *timer = users_timer[sockfd].timer;

    if (1 == m_server->m_actormodel) {
        // ★ Reactor 模型：worker 写数据，worker 通知完成
        if (timer) adjust_timer_wheel(m_timer_wheel, users_timer[sockfd], TIMEOUT);
        if (!m_server->m_pool->append(m_server->users + sockfd, 1)) {
            deal_timer_wheel(m_timer_wheel, users_timer[sockfd]);
        }
        // EPOLLONESHOT 确保此 fd 在处理完成前不会再次触发
        return;
    }
    // ★ Proactor 模型：reactor 直接写数据
    if (m_server->users[sockfd].write()) {
        if (timer) adjust_timer_wheel(m_timer_wheel, users_timer[sockfd], TIMEOUT);
    } else {
        deal_timer_wheel(m_timer_wheel, users_timer[sockfd]);
    }
}

// 主线程通过此方法分发新连接
void SubReactor::add_connection(int connfd, struct sockaddr_in addr) {
    {
        std::lock_guard<std::mutex> lock(m_conn_mutex);
        m_pending_conns.emplace(connfd, addr);
    }
    uint64_t one = 1;
    write(m_evfd, &one, sizeof(one));
}

/**
 * SubReactor::event_loop()
 * 
 * 子反应堆事件循环。
 * 使用 eventfd 驱动完成通知，消除轮询，避免 cache line bouncing。
 * 
 * 关键设计要点：
 * 1. EPOLLONESHOT 提供天然的互斥 — fd 触发一次后不再通知，直到 worker 通过 modfd() 重新注册。
 * 2. Completion eventfd 让 reactor 无需轮训原子变量，被动等待 worker 通知即可。
 * 3. 内部 fd（timerfd、evfd、completion_fd）优先处理，再处理普通连接事件。
 */
void SubReactor::event_loop()
{
    // ============================================================
    // 一次性初始化（while 之前）
    // ============================================================
    init_timerfd();

    epoll_event events[MAX_EVENT_NUMBER];

    // ============================================================
    // 事件循环 — 纯事件驱动，零轮询
    // ============================================================
    while (m_running)
    {
        int num = epoll_wait(m_epollfd, events, MAX_EVENT_NUMBER, -1);
        if (num < 0)
        {
            if (errno == EINTR)
            {
                if (!m_running) break;
                continue;
            }
            break;
        }

        // ──── 第一遍：优先处理内部控制事件 ────
        bool has_timer_tick = false;
        for (int i = 0; i < num; ++i)
        {
            int sockfd = events[i].data.fd;

            if (sockfd == m_timerfd)
            {
                uint64_t expirations;
                read(m_timerfd, &expirations, sizeof(expirations));

                int ticks = (expirations > 2) ? 2 : static_cast<int>(expirations);
                for (int t = 0; t < ticks; ++t)
                {
                    m_timer_wheel.tick();
                }
                events[i].data.fd = -1;  // 标记已处理
                has_timer_tick = true;
            }
            else if (sockfd == m_evfd)
            {
                handle_new_connections();
                events[i].data.fd = -1;  // 标记已处理
            }
            else if (sockfd == m_completion_fd)
            {
                handle_completions();
                events[i].data.fd = -1;  // 标记已处理
            }
        }

        // ──── 第二遍：处理普通连接事件 ────
        for (int i = 0; i < num; ++i)
        {
            int sockfd = events[i].data.fd;
            if (sockfd < 0) continue;  // 已处理

            if (events[i].events & (EPOLLRDHUP | EPOLLHUP | EPOLLERR))
            {
                deal_timer_wheel(m_timer_wheel, users_timer[sockfd]);
            }
            else if (events[i].events & EPOLLIN)
            {
                dealwithread(sockfd);
            }
            else if (events[i].events & EPOLLOUT)
            {
                dealwithwrite(sockfd);
            }
        }

        // ──── 第三遍：处理控制事件中可能被忽略的 timer tick ────
        // （实际上 tick 已在第一遍处理，这里留作 future 扩展）
        (void)has_timer_tick;
    }
}
