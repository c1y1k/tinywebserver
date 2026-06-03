#ifndef OBJECT_POOL_H
#define OBJECT_POOL_H

#include <list>
#include <exception>
#include <functional>
#include "../lock/locker.h"

/*
 * 通用对象池模板类。
 *
 * 管理一组可重用的对象，支持 acquire / release 操作。
 * 创建对象的方式通过工厂函数指定（默认为 T() 构造）。
 * 线程安全。
 */
template <typename T>
class object_pool
{
public:
    /*
     * @param max_size   池中最多容纳的对象数（包括已借出和空闲的）
     * @param factory    创建新对象的工厂函数，默认为 T()
     */
    explicit object_pool(int max_size,
                         std::function<T *()> factory = []() { return new T(); })
        : m_max_size(max_size), m_created(0), m_factory(factory)
    {
        if (max_size <= 0)
        {
            throw std::exception();
        }
    }

    ~object_pool()
    {
        destroy();
    }

    /* 从池中获取一个空闲对象。如果池未满且无空闲，则新建一个。 */
    T *acquire()
    {
        m_lock.lock();

        /* 有空闲对象时直接从空闲列表取出 */
        if (!m_free.empty())
        {
            T *obj = m_free.front();
            m_free.pop_front();
            m_lock.unlock();
            return obj;
        }

        /* 无空闲对象但还可以创建新对象 */
        if (m_created < m_max_size)
        {
            T *obj = m_factory();
            if (obj == nullptr)
            {
                m_lock.unlock();
                return nullptr;
            }
            ++m_created;
            m_lock.unlock();
            return obj;
        }

        /* 池已满且无空闲：阻塞等待直到有对象被归还 */
        m_lock.unlock();
        m_sem.wait();
        return acquire();   // 重试
    }

    /* 归还一个对象到池中 */
    bool release(T *obj)
    {
        if (obj == nullptr)
        {
            return false;
        }

        m_lock.lock();
        m_free.push_back(obj);
        m_lock.unlock();

        m_sem.post();       // 唤醒一个正在等待获取的线程
        return true;
    }

    /* 销毁池中所有空闲对象，并重置计数 */
    void destroy()
    {
        m_lock.lock();
        for (auto &obj : m_free)
        {
            delete obj;
        }
        m_free.clear();
        m_created = 0;
        m_lock.unlock();
    }

    /* 返回当前空闲对象数量 */
    int free_count() const
    {
        return static_cast<int>(m_free.size());
    }

    /* 返回已创建对象总数 */
    int created_count() const
    {
        return m_created;
    }

    /* 返回池最大容量 */
    int max_size() const
    {
        return m_max_size;
    }

private:
    object_pool(const object_pool &) = delete;
    object_pool &operator=(const object_pool &) = delete;

    int m_max_size;                   // 最大对象数
    int m_created;                    // 已创建的对象总数
    std::function<T *()> m_factory;   // 工厂函数
    std::list<T *> m_free;            // 空闲对象链表
    locker m_lock;                    // 保护 m_free / m_created
    sem m_sem;                        // 信号量，用于线程等待
};

/*
 * RAII 包装类：构造时从 object_pool 借出一个对象，析构时自动归还。
 * 用法：
 *   object_raii<MyObj> raii(pool);
 *   MyObj *obj = raii.get();
 *   // 使用 obj ...
 *   // 离开作用域自动归还
 */
template <typename T>
class object_raii
{
public:
    object_raii(object_pool<T> *pool)
        : m_pool(pool), m_obj(nullptr)
    {
        if (m_pool)
        {
            m_obj = m_pool->acquire();
        }
    }

    ~object_raii()
    {
        if (m_pool && m_obj)
        {
            m_pool->release(m_obj);
        }
    }

    /* 禁止拷贝 */
    object_raii(const object_raii &) = delete;
    object_raii &operator=(const object_raii &) = delete;

    /* 允许移动 */
    object_raii(object_raii &&other) noexcept
        : m_pool(other.m_pool), m_obj(other.m_obj)
    {
        other.m_pool = nullptr;
        other.m_obj = nullptr;
    }

    object_raii &operator=(object_raii &&other) noexcept
    {
        if (this != &other)
        {
            if (m_pool && m_obj)
            {
                m_pool->release(m_obj);
            }
            m_pool = other.m_pool;
            m_obj = other.m_obj;
            other.m_pool = nullptr;
            other.m_obj = nullptr;
        }
        return *this;
    }

    T *get() const { return m_obj; }
    T *operator->() const { return m_obj; }
    T &operator*() const { return *m_obj; }
    explicit operator bool() const { return m_obj != nullptr; }

private:
    object_pool<T> *m_pool;
    T *m_obj;
};

#endif // OBJECT_POOL_H
