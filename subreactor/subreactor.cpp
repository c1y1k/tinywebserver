#include "subreactor.h"
#include "../webserver.h"
#include <cstring>

void SubReactor::remove_pending_reactor_task(int sockfd) {
    m_pending_reactor_tasks.erase(sockfd);
}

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
    if (m_thread.joinable()) {
        m_thread.join();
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

    if (user_data->reactor_ptr) {
        user_data->reactor_ptr->remove_pending_reactor_task(fd);
    }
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

void SubReactor::deal_timer_wheel(time_wheel &wheel, client_data &client) {
    int fd = client.sockfd;

    tw_timer *timer = client.timer;
    if (timer) {
        if (fd != -1) {
            timer->cb_func(&client);
        }
        wheel.del_timer(timer);
    } else if (fd != -1) {
        if (client.conn) {
            client.conn->close_conn();
        } else {
            epoll_ctl(client.epollfd, EPOLL_CTL_DEL, fd, 0);
            close(fd);
        }
        client.sockfd = -1;
    }

    remove_pending_reactor_task(fd);
}

// 为新连接初始化 http_conn 并添加定时器
void SubReactor::timer(int connfd, struct sockaddr_in client_address) {
    m_server->users[connfd].init(connfd, client_address, m_server->m_root,
                                 m_server->m_SQLVerify, m_server->m_CONNTrigmode,
                                 m_server->m_close_log, m_server->m_user,
                                 m_server->m_passWord, m_server->m_databaseName, m_epollfd);

    users_timer[connfd].address = client_address;
    users_timer[connfd].sockfd = connfd;
    users_timer[connfd].epollfd = m_epollfd;
    users_timer[connfd].timer = nullptr;
    users_timer[connfd].conn = &m_server->users[connfd];
    users_timer[connfd].reactor_id = m_id;
    users_timer[connfd].reactor_ptr = this;

    tw_timer *timer = m_timer_wheel.add_timer(TIMEOUT);
    if (timer) {
        timer->user_data = &users_timer[connfd];
        timer->cb_func = SubReactor::timer_callback;
        users_timer[connfd].timer = timer;
    }
}

// 处理读事件
void SubReactor::dealwithread(int sockfd) {
    tw_timer *timer = users_timer[sockfd].timer;

    if (1 == m_server->m_actormodel) {
        if (timer) adjust_timer_wheel(m_timer_wheel, users_timer[sockfd], TIMEOUT);
        if (m_server->m_pool->append(m_server->users + sockfd, 0)) {
            m_pending_reactor_tasks.insert(sockfd);
        } else {
            deal_timer_wheel(m_timer_wheel, users_timer[sockfd]);
        }
        return;
    } 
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
        if (timer) adjust_timer_wheel(m_timer_wheel, users_timer[sockfd], TIMEOUT);
        if (m_server->m_pool->append(m_server->users + sockfd, 1)) {
            m_pending_reactor_tasks.insert(sockfd);
        } else {
            deal_timer_wheel(m_timer_wheel, users_timer[sockfd]);
        }
        return;
    }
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

// ★ 子线程事件循环 — 检查 m_running 并处理 epoll 事件
void SubReactor::event_loop() {
    epoll_event events[MAX_EVENT_NUMBER];
    while (m_running) {
        int num = epoll_wait(m_epollfd, events, MAX_EVENT_NUMBER, 1000);
        if (num < 0) 
        {
            if (errno == EINTR) {
                if (!m_running) break;  // 收到停止信号且在关闭中，直接退出
                continue;
            }
            break;
        }
        for (int i = 0; i < num; ++i) {
            int sockfd = events[i].data.fd;
            if (sockfd == m_evfd) {
                handle_new_connections();
            } else if (events[i].events & (EPOLLRDHUP | EPOLLHUP | EPOLLERR)) {
                deal_timer_wheel(m_timer_wheel, users_timer[sockfd]);
            } else if (events[i].events & EPOLLIN) {
                dealwithread(sockfd);
            } else if (events[i].events & EPOLLOUT) {
                dealwithwrite(sockfd);
            }
        }
        // 异步 Reactor：处理已完成的任务
        for (auto it = m_pending_reactor_tasks.begin(); it != m_pending_reactor_tasks.end(); ) {
            int fd = *it;
            if (1 == m_server->users[fd].improv) {
                if (1 == m_server->users[fd].timer_flag) {
                    deal_timer_wheel(m_timer_wheel, users_timer[fd]);
                    m_server->users[fd].timer_flag = 0;
                    m_server->users[fd].improv = 0;
                    it = m_pending_reactor_tasks.upper_bound(fd);
                } else {
                    m_server->users[fd].improv = 0;
                    it = m_pending_reactor_tasks.erase(it);
                }
            } else {
                ++it;
            }
        }
        m_timer_wheel.tick();
    }
}

// ★ 析构函数 — 如果线程还在运行则 detach（stop() 应已提前调用）
SubReactor::~SubReactor() {
    if (m_thread.joinable()) {
        m_thread.detach();
    }
    close(m_epollfd);
    close(m_evfd);
}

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
