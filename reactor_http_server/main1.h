#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <fcntl.h>
#include <mutex>
#include <netinet/in.h>
#include <pthread.h>
#include <string>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>
#include <unordered_map>
#include "simple_http.h"

constexpr int IO_thread_num = 16;
constexpr int max_events = 6144;
int g_listenfd = -1;

struct Connection {
    int fd;
    sockaddr_in peer_addr;
    std::string recv_buffer;
    std::string send_buffer;
    bool close_after_write = false;  // 对端半关闭或请求出错时，先写完已有响应

    Connection(int fd, const sockaddr_in& addr) : fd(fd), peer_addr(addr) {}
    Connection(const Connection&) = delete;
    Connection& operator=(const Connection&) = delete;
    ~Connection() { close(fd); }
};

// 表负责对象的生命周期。移交成功后只有所属 Reactor 能读写或删除该连接。
std::mutex g_conn_mutex;
std::unordered_map<int, Connection> g_conn_map;

//2. Reactor 核心（IO 线程封装）

struct Reactor{
    int epollfd=-1; //当前 IO 线程的 epoll fd
    pthread_t pid;  //线程 ID
};
Reactor g_reactors[IO_thread_num];  // IO 线程数组

int set_non_blocking(int fd){
    // 步骤1：获取当前标志（F_GETFL）
    int flags=fcntl(fd,F_GETFL,0);
    if(flags==-1){
        perror("fcntl F_GETFL failed!");
        return  -1;
    }
    // 步骤2：添加 O_NONBLOCK 标志（按位或）
    // 注意：不要直接赋值！否则会覆盖原有标志（比如O_RDWR）
    if(fcntl(fd,F_SETFL,flags | O_NONBLOCK)==-1){
        perror("fcntl F_SETFL failed!");
        return -1;
    }
    return 0;
}

// 向 epoll 注册/修改/删除事件
int epoll_operate(int epollfd,int op,int fd,uint32_t events){
    struct epoll_event ev;
    ev.data.fd=fd;
    ev.events=events;
    return epoll_ctl(epollfd,op,fd,&ev);
}

// true 表示保留连接，false 表示交给 Reactor 关闭。收发函数都不释放对象。
bool to_recv(Connection* conn) {
    char buf[4096];
    while (true) {
        ssize_t n = recv(conn->fd, buf, sizeof(buf), 0);
        if (n > 0) {
            conn->recv_buffer.append(buf, n);
            continue;
        }
        if (n == 0) {
            conn->close_after_write = true;
            break;
        }
        if (errno == EINTR) continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK) break;
        return false;
    }

    // 一次读取可能包含多条完整请求，也可能只收到下一条请求的一部分。
    auto& input = conn->recv_buffer;
    size_t consumed = 0;
    while (consumed < input.size()) {
        HttpRequest req;
        int n = http_parse_request(input.data() + consumed, input.size() - consumed, &req);
        if (n == -1) break;  // 留在缓冲区，等待下一次 EPOLLIN
        if (n == -2 && req.method != HTTP_METHOD_UNKNOWN) return false;

        char response[8192];
        int len = http_build_response(&req, response, sizeof(response));
        if (len <= 0 || len >= static_cast<int>(sizeof(response))) return false;
        conn->send_buffer.append(response, len);  // 保留上一次尚未发完的数据
        if (n == -2) {
            // 无法确定错误请求的边界，发完 405 后关闭。
            conn->close_after_write = true;
            break;
        }
        consumed += n;
    }
    input.erase(0, consumed);
    return !conn->close_after_write || !conn->send_buffer.empty();
}

bool to_send(Connection* conn) {
    auto& output = conn->send_buffer;
    size_t sent = 0;
    while (sent < output.size()) {
        ssize_t n = send(conn->fd, output.data() + sent, output.size() - sent, MSG_NOSIGNAL);
        if (n > 0) {
            sent += n;
            continue;
        }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            output.erase(0, sent);  // 剩余部分等下一次 EPOLLOUT
            return true;
        }
        return false;
    }
    output.clear();
    return !conn->close_after_write;
}

void* reactor_thread_func(void* args) {
    Reactor* reactor = static_cast<Reactor*>(args);
    const int epfd = reactor->epollfd;
    epoll_event ev[max_events];

    while (true) {
        int count = epoll_wait(epfd, ev, max_events, -1);
        if (count == -1) {
            if (errno == EINTR) continue;
            perror("epoll_wait");
            break;
        }

        for (int i = 0; i < count; ++i) {
            const int fd = ev[i].data.fd;
            const uint32_t events = ev[i].events;
            Connection* conn;
            {
                std::lock_guard<std::mutex> lock(g_conn_mutex);
                auto it = g_conn_map.find(fd);
                if (it == g_conn_map.end()) continue;
                // 在锁内取地址。unordered_map 扩容不会使元素指针失效。
                conn = &it->second;
            }

            const bool pending = !conn->send_buffer.empty();
            bool alive = !(events & (EPOLLERR | EPOLLHUP));
            if (alive && !conn->close_after_write && (events & EPOLLIN)) {
                alive = to_recv(conn);
            }
            // 新响应直接尝试发送。上次写满了才需要等可写通知。
            if (alive && !conn->send_buffer.empty() && (!pending || (events & EPOLLOUT))) {
                alive = to_send(conn);
            }

            // 只有发送缓冲区从空变非空，或从非空变空，才需要修改监听事件。
            const bool want_write = !conn->send_buffer.empty();
            if (alive && pending != want_write) {
                uint32_t mask = EPOLLIN | EPOLLET;
                if (want_write) mask |= EPOLLOUT;
                alive = epoll_operate(epfd, EPOLL_CTL_MOD, fd, mask) == 0;
            }

            if (!alive) {
                epoll_operate(epfd, EPOLL_CTL_DEL, fd, 0);
                std::lock_guard<std::mutex> lock(g_conn_mutex);
                g_conn_map.erase(fd);  // 析构 Connection 并关闭 fd，此后不再访问 conn
            }
        }
    }

    // epoll_wait 永久失败时，阻止 Acceptor 继续投递，并清理本线程的连接。
    std::lock_guard<std::mutex> lock(g_conn_mutex);
    reactor->epollfd = -1;
    close(epfd);
    for (auto it = g_conn_map.begin(); it != g_conn_map.end();) {
        if (&g_reactors[it->first % IO_thread_num] == reactor)
            it = g_conn_map.erase(it);
        else
            ++it;
    }
    return nullptr;
}

//3. Acceptor 线程（接收新连接）

// 初始化监听 fd
int create_listen_server(int port){
    g_listenfd=socket(AF_INET,SOCK_STREAM ,0);
    if(g_listenfd<0){
        perror("socket() error!");
        return -1;
    }
    int opt = 1;
    //允许绑定处于 TIME_WAIT 状态的端口；
    if(setsockopt(g_listenfd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt))==-1){
        perror("setsockopt(SO_REUSEADDR) error!");
        close(g_listenfd);
        return -1;
    }
    //允许多个独立进程绑定同一个端口
    if(setsockopt(g_listenfd,SOL_SOCKET,SO_REUSEPORT,&opt,sizeof(opt))==-1){
        perror("setsockopt(SO_REUSEAPORT) error!");
        close(g_listenfd);
        return -1;
    }
    //struct sockaddr_in servaddr;
    //memset(&servaddr,0,sizeof(servaddr));
    struct sockaddr_in servaddr={};
    servaddr.sin_family=AF_INET;
    servaddr.sin_port=htons(port);
    servaddr.sin_addr.s_addr=htonl(INADDR_ANY);
    if(bind(g_listenfd,(struct sockaddr*)&servaddr,sizeof(servaddr))==-1){
        perror("bind() error!");
        close(g_listenfd);
        return -1;
    }

    if(listen(g_listenfd,65535)!=0){
        perror("listen() error!");
        close(g_listenfd);
        return -1;
    }
    if(set_non_blocking(g_listenfd)==-1){
        perror("set_non_blocking() error!");
        close(g_listenfd);
        return -1;
    }
    return 0;
}

// Acceptor 线程主函数
void* accept_thread_func(void*args){
    // 创建 Acceptor 线程的 epoll 实例
    int accept_epollfd=epoll_create(1);
    if(accept_epollfd==-1){
        perror("epoll_create() error!");
        pthread_exit(nullptr);
    }
    
    // 将监听套接字注册到 epoll（边缘触发模式）
    if(epoll_operate(accept_epollfd,EPOLL_CTL_ADD,g_listenfd,EPOLLIN | EPOLLET)==-1){
        perror("epoll_ctl() error!");
        close(accept_epollfd);
        pthread_exit(nullptr);
    }
    
    struct epoll_event accept_ev;
    // std::cout << "Acceptor thread start, tid: " <<std::this_thread::get_id() << std::endl;
    
    while(true){
        // 等待监听套接字有连接事件
        int n=epoll_wait(accept_epollfd,&accept_ev,1,-1);
        if(n==-1){
            if(errno==EINTR) continue;
            perror("epoll_wait() error!");
            break;
        }
        
        // 批量接受连接（ET 模式要求：必须循环到 EAGAIN）
        while(true){
            struct sockaddr_in client_addr;
            socklen_t len=sizeof(client_addr);
            int clientfd=accept(g_listenfd,(struct sockaddr*)&client_addr,&len);
            if(clientfd==-1){
                if(errno==EINTR)    continue;
                else if(errno==EAGAIN || errno==EWOULDBLOCK)  break;  // 连接处理完
                else{
                    perror("accept() error!");
                    break;
                }
            }
            // std::cout << "New connection, fd: " << clientfd << ", client: " 
            //           << inet_ntoa(client_addr.sin_addr) << ":" << ntohs(client_addr.sin_port) << std::endl;
            if(set_non_blocking(clientfd)!=0){
                perror("set_non_blocking() error!");
                close(clientfd);
                continue;
            }
            Reactor& reactor = g_reactors[clientfd % IO_thread_num];
            std::lock_guard<std::mutex> lock(g_conn_mutex);
            if (reactor.epollfd < 0) {
                close(clientfd);
                continue;
            }

            // 先建表项再注册。解锁后 Acceptor 不再使用这个连接。
            g_conn_map.try_emplace(clientfd, clientfd, client_addr);
            if (epoll_operate(reactor.epollfd, EPOLL_CTL_ADD, clientfd, EPOLLIN | EPOLLET) == -1) {
                perror("epoll_ctl ADD client");
                g_conn_map.erase(clientfd);  // 注册失败，回滚并关闭 fd
            }
        }
    }
    close(accept_epollfd);
    pthread_exit(nullptr);
}
