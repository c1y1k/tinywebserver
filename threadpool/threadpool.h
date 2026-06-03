#ifndef THREADPOOL_H
#define THREADPOOL_H

#include <list>
#include <cstdio>
#include <exception>
#include <pthread.h>
#include <atomic>
#include "../lock/locker.h"
#include "../CGImysql/sql_connection_pool.h"

template <typename T>
class threadpool
{
public:
    /*thread_number是线程池中线程的数量，max_requests是请求队列中最多允许的、等待处理的请求的数量*/
    threadpool(int actor_model, connection_pool *connPool, int thread_number = 8, int max_request = 10000);
    ~threadpool();
    bool append(T *request, int state);
    bool append_p(T *request);

    /* 停止线程池，所有工作线程退出 */
    void shutdown();

private:
    /*工作线程运行的函数，它不断从工作队列中取出任务并执行之*/
    static void *worker(void *arg);
    void run();

private:
    int m_thread_number;        //线程池中的线程数
    int m_max_requests;         //请求队列中允许的最大请求数
    pthread_t *m_threads;       //描述线程池的数组，其大小为m_thread_number
    std::list<T *> m_workqueue; //请求队列
    locker m_queuelocker;       //保护请求队列的互斥锁
    sem m_queuestat;            //是否有任务需要处理
    connection_pool *m_connPool;  //数据库
    int m_actor_model;          //模型切换

    std::atomic<bool> m_stop;   // ★ 停止标志，通知线程退出
};
template <typename T>
threadpool<T>::threadpool( int actor_model, connection_pool *connPool, int thread_number, int max_requests) 
    : m_actor_model(actor_model), m_thread_number(thread_number), m_max_requests(max_requests), 
      m_threads(NULL), m_connPool(connPool), m_stop(false)
{
    if (thread_number <= 0 || max_requests <= 0)
        throw std::exception();
    m_threads = new pthread_t[m_thread_number];
    if (!m_threads)
        throw std::exception();
    for (int i = 0; i < thread_number; ++i)
    {
        if (pthread_create(m_threads + i, NULL, worker, this) != 0)
        {
            delete[] m_threads;
            throw std::exception();
        }
        // ★ 不再 detach，让析构函数可以 join 等待线程结束
    }
}
template <typename T>
threadpool<T>::~threadpool()
{
    shutdown();
    delete[] m_threads;
}

template <typename T>
void threadpool<T>::shutdown()
{
    m_stop = true;
    // 唤醒所有等待信号量的线程，让它们检查 m_stop 并退出
    for (int i = 0; i < m_thread_number; ++i) {
        m_queuestat.post();
    }
    // 等待所有线程结束
    for (int i = 0; i < m_thread_number; ++i) {
        if (m_threads[i]) {
            pthread_join(m_threads[i], NULL);
            m_threads[i] = 0;
        }
    }
}

template <typename T>
bool threadpool<T>::append(T *request, int state)
{
    m_queuelocker.lock();
    if (m_workqueue.size() >= m_max_requests)
    {
        m_queuelocker.unlock();
        return false;
    }
    request->m_state = state;
    m_workqueue.push_back(request);
    m_queuelocker.unlock();
    m_queuestat.post();
    return true;
}
template <typename T>
bool threadpool<T>::append_p(T *request)
{
    m_queuelocker.lock();
    if (m_workqueue.size() >= m_max_requests)
    {
        m_queuelocker.unlock();
        return false;
    }
    m_workqueue.push_back(request);
    m_queuelocker.unlock();
    m_queuestat.post();
    return true;
}
template <typename T>
void *threadpool<T>::worker(void *arg)
{
    threadpool *pool = (threadpool *)arg;
    pool->run();
    return pool;
}
template <typename T>
void threadpool<T>::run()
{
    while (true)
    {
        m_queuestat.wait();
        
        // ★ 检查停止标志
        if (m_stop) {
            break;
        }

        m_queuelocker.lock();
        if (m_workqueue.empty())
        {
            m_queuelocker.unlock();
            continue;
        }
        T *request = m_workqueue.front();
        m_workqueue.pop_front();
        m_queuelocker.unlock();
        if (!request)
            continue;

        // ★ 不再使用 impro/timer_flag 原子变量轮询，
        //    改用 notify_completion() 事件驱动通知 reactor。
        //    注意：仅 Reactor 模型需要通知；Proactor 模型下 reactor
        //    通过 EPOLLOUT 事件直接处理写操作。

        if (1 == m_actor_model)
        {
            // ========== Reactor 模型 ==========
            // reactor 调度 I/O，工作线程处理 / 写入
            if (0 == request->m_state)
            {
                // 读任务：reactor 已读取数据，worker 处理并构建响应
                if (request->read_once())
                {
                    connectionRAII mysqlcon(&request->mysql, m_connPool);
                    bool ok = request->process();   // ★ process() 返回 bool
                    if (request->m_reactor) {
                        request->m_reactor->notify_completion(request->m_sockfd, ok ? 0 : 1);
                    }
                }
                else
                {
                    // 读失败，通知 reactor 关闭连接
                    if (request->m_reactor) {
                        request->m_reactor->notify_completion(request->m_sockfd, 1);
                    }
                }
            }
            else
            {
                // 写任务：worker 写入响应
                if (request->write())
                {
                    // 写入成功，通知 reactor
                    if (request->m_reactor) {
                        request->m_reactor->notify_completion(request->m_sockfd, 0);
                    }
                }
                else
                {
                    // 写入失败，通知 reactor 关闭连接
                    if (request->m_reactor) {
                        request->m_reactor->notify_completion(request->m_sockfd, 1);
                    }
                }
            }
        }
        else
        {
            // ========== Proactor 模型 ==========
            // reactor 处理所有 I/O（read/write），worker 只处理计算。
            // process() 内部通过 process_write() → modfd(EPOLLOUT)
            // 通知 reactor 可以开始发送响应。
            // 无需 notify_completion - reactor 通过 EPOLLOUT 事件驱动。
            connectionRAII mysqlcon(&request->mysql, m_connPool);
            request->process();
        }
    }
}
#endif
