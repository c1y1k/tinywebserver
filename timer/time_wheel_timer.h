#ifndef TIME_WHEEL_TIMER
#define TIME_WHEEL_TIMER

#include <time.h>
#include <netinet/in.h>
#include <stdio.h>
#include <sys/socket.h>   // 为 sockaddr_in 的完整定义提供保障

#define BUFFER_SIZE 64

class tw_timer;   // 前向声明
class http_conn;  // 前向声明，用于 client_data 中的指针

class SubReactor;

/* 绑定 socket 和定时器的用户数据结构 */
struct client_data {
    struct sockaddr_in address;   // 客户端地址
    int sockfd;                   // socket 描述符
    char buf[BUFFER_SIZE];        // 读缓冲区
    tw_timer *timer;              // 指向关联的定时器
    int epollfd;
    http_conn *conn;              // 指向对应的 http_conn 对象，便于回调中彻底清理
    int reactor_id;
    SubReactor* reactor_ptr;
};

/* 定时器类（时间轮节点） */
class tw_timer {
public:
    tw_timer(int rot, int ts)
        : next(NULL), prev(NULL), rotation(rot), time_slot(ts) {}

public:
    int rotation;                 // 记录定时器在时间轮上还需转动多少圈后才生效
    int time_slot;                // 记录定时器属于时间轮上的哪个槽（槽号）
    void (*cb_func)(client_data *); // 定时器回调函数
    client_data *user_data;       // 客户数据，回调参数
    tw_timer *next;               // 指向同一个槽内的下一个定时器
    tw_timer *prev;               // 指向同一个槽内的上一个定时器
};

/* 时间轮类 */
class time_wheel {
public:
    time_wheel() : cur_slot(0) {
        for (int i = 0; i < N; ++i) {
            slots[i] = NULL;      // 初始化每个槽为空
        }
    }

    ~time_wheel() {
        /* 遍历每个槽，销毁所有定时器 */
        for (int i = 0; i < N; ++i) {
            tw_timer *tmp = slots[i];
            while (tmp) {
                slots[i] = tmp->next;
                /* 防止 client_data 持有悬挂指针 */
                if (tmp->user_data) {
                    tmp->user_data->timer = nullptr;
                }
                delete tmp;
                tmp = slots[i];
            }
        }
    }

    /*
     * 根据超时值 timeout 创建一个定时器，并把它插入到正确的槽中。
     * 参数 timeout 为相对时间（秒）。
     * 返回创建的定时器指针，便于后续操作（如删除、调整）。
     */
    tw_timer *add_timer(int timeout) {
        //printf("add_timer() %d\n",timeout);
        if (timeout < 0) {
            return NULL;
        }

        int ticks = 0;
        /*
         * 计算定时器需要经过多少个滴答（tick）后才触发。
         * 如果 timeout 小于槽间隔 SI，至少需要 1 个滴答；
         * 否则向下取整为 timeout / SI。
         */
        if (timeout < SI) {
            ticks = 1;
        } else {
            ticks = timeout / SI;
        }

        /* 计算定时器需要转多少圈后生效 */
        int rotation = ticks / N;
        /* 计算定时器应该被插入哪个槽（基于当前槽位置计算偏移） */
        int ts = (cur_slot + (ticks % N)) % N;

        tw_timer *timer = new tw_timer(rotation, ts);

        /* 如果目标槽为空，则直接作为槽的头结点 */
        if (!slots[ts]) {
            //printf("add timer, rotation is %d, ts is %d, cur_slot is %d\n", rotation, ts, cur_slot);
            slots[ts] = timer;
        } else {
            /* 否则插入到槽链表的头部（无序插入） */
            timer->next = slots[ts];
            slots[ts]->prev = timer;
            slots[ts] = timer;
        }

        return timer;
    }

    /*
     * 删除指定的定时器 timer。
     * 该定时器可能位于某个槽链表的任意位置。
     * 删除前会清除 client_data 对它的引用，防止悬挂指针。
     */
    void del_timer(tw_timer *timer) {
        if (!timer) {
            return;
        }

        /* 清除 client_data 对即将删除的定时器的引用，防止悬挂指针 */
        if (timer->user_data) {
            timer->user_data->timer = nullptr;
        }

        int ts = timer->time_slot;
        if (timer == slots[ts]) {
            /* 要删除的定时器是槽的头结点 */
            slots[ts] = slots[ts]->next;
            if (slots[ts]) {
                slots[ts]->prev = NULL;
            }
            delete timer;
        } else {
            /* 从链表中间或尾部移除 */
            timer->prev->next = timer->next;
            if (timer->next) {
                timer->next->prev = timer->prev;
            }
            delete timer;
        }
    }

    /*
     * 心搏函数：每隔 SI 时间调用一次。
     * 时间轮向前滚动一个槽，处理当前槽中的所有定时器：
     *   - 若 rotation > 0，则将其 rotation 减 1；
     *   - 若 rotation == 0，说明定时器到期，执行回调并删除。
     */
    void tick() {
        tw_timer *tmp = slots[cur_slot];

        while (tmp) {
        //printf("tick\n");
            if (tmp->rotation > 0) {
                /* 还未轮到，圈数减1 */
                tmp->rotation--;
                tmp = tmp->next;
            } else {
                /* 定时器到期，执行回调 */
                tmp->cb_func(tmp->user_data);

                /* 清除 client_data 对即将删除的定时器的引用 */
                if (tmp->user_data) {
                    tmp->user_data->timer = nullptr;
                }

                if (tmp == slots[cur_slot]) {
                    /* 删除的是槽的头结点 */
                    //printf("delete header in cur_slot\n");
                    slots[cur_slot] = tmp->next;
                    delete tmp;
                    if (slots[cur_slot]) {
                        slots[cur_slot]->prev = NULL;
                    }
                    tmp = slots[cur_slot];
                } else {
                    /* 删除的是中间或尾部节点 */
                    //printf("delete noheader in cur_slot\n");
                    tmp->prev->next = tmp->next;
                    if (tmp->next) {
                        tmp->next->prev = tmp->prev;
                    }
                    tw_timer *tmp2 = tmp->next;
                    delete tmp;
                    tmp = tmp2;
                }
            }
        }

        /* 转动时间轮，当前槽编号加1 */
        cur_slot = (cur_slot + 1) % N;
    }

private:
    /* 时间轮上槽的数量（60 秒一圈） */
    static const int N = 60;
    /* 槽间隔为 1 秒，即时间轮每 1 秒转动一次 */
    static const int SI = 1;

    tw_timer *slots[N];   // 时间轮的槽数组，每个槽是一个定时器链表
    int cur_slot;         // 当前槽的位置（指针）
};

#endif // TIME_WHEEL_TIMER
