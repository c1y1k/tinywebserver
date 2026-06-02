CC = g++
CFLAGS = -g -I/usr/include/mysql -std=c++11
LDFLAGS = -L/usr/lib64/mysql -lmysqlclient -lpthread

all: server CGISQL.cgi

server: main.cpp http/http_conn.cpp log/log.cpp CGImysql/sql_connection_pool.cpp webserver.cpp config.cpp subreactor/subreactor.cpp
	$(CC) -o server $^ $(CFLAGS) $(LDFLAGS)

CGISQL.cgi: CGImysql/sign.cpp
	$(CC) -o ./root/CGISQL.cgi $^ $(CFLAGS) $(LDFLAGS)

clean:
	rm -f server ./root/CGISQL.cgi
