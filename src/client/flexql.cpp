/*
 * FlexQL client library
 * Depth-1 INSERT pipeline: send INSERT, return immediately.
 * On next call, drain the previous response first (one-ahead overlap).
 */
#include "flexql.h"
#include <sys/socket.h>
#include <sys/un.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <cstring>
#include <cstdlib>
#include <cctype>
#include <string>

#define UNIX_SOCK "/tmp/flexql.sock"
#define RBUF_INIT (4*1024*1024)

struct FlexQL {
    int    fd;
    char  *rbuf;
    size_t rbufsz;
    int    pending;
    size_t filled;
};

static bool isLocal(const char *h){
    return strcmp(h,"127.0.0.1")==0||strcmp(h,"localhost")==0||strcmp(h,"::1")==0;
}

/* Drain exactly one response from the server */
static int drainOne(FlexQL *db,
                    int(*cb)(void*,int,char**,char**),
                    void *arg, char **errmsg)
{
    bool done=false, hasErr=false;
    char *errStart=nullptr; size_t errLen=0;

    while(!done){
        if(db->filled==db->rbufsz){
            size_t ns=db->rbufsz*2;
            char *nb=(char*)realloc(db->rbuf,ns);
            if(!nb) return FLEXQL_ERROR;
            db->rbuf=nb; db->rbufsz=ns;
        }
        ssize_t r=recv(db->fd,db->rbuf+db->filled,db->rbufsz-db->filled,0);
        if(r<=0) return FLEXQL_ERROR;
        db->filled+=(size_t)r;

        size_t lineStart=0;
        while(lineStart<db->filled){
            char *nl=(char*)memchr(db->rbuf+lineStart,'\n',db->filled-lineStart);
            if(!nl)break;
            size_t ll=(size_t)(nl-(db->rbuf+lineStart));
            char *line=db->rbuf+lineStart;
            lineStart=(size_t)(nl-db->rbuf)+1;

            if(ll==3&&line[0]=='E'&&line[1]=='N'&&line[2]=='D'){done=true;break;}
            if(ll==2&&line[0]=='O'&&line[1]=='K')continue;
            if(ll>=6&&line[0]=='E'&&line[1]=='R'&&line[2]=='R'){
                hasErr=true; errStart=line+6; errLen=ll-6; continue;
            }
            if(cb&&ll>=4&&line[0]=='R'&&line[1]=='O'&&line[2]=='W'&&line[3]==' '){
                char save=line[ll]; line[ll]='\0';
                char *row=line+4; char *col=(char*)"row";
                int ret=cb(arg,1,&row,&col);
                line[ll]=save;
                if(ret!=0){done=true;break;}
            }
        }
        if(lineStart>0){
            size_t rem=db->filled-lineStart;
            if(rem)memmove(db->rbuf,db->rbuf+lineStart,rem);
            db->filled=rem;
        }
    }

    db->pending--;

    if(hasErr){
        if(errmsg&&errStart){
            *errmsg=(char*)malloc(errLen+1);
            if(*errmsg){memcpy(*errmsg,errStart,errLen);(*errmsg)[errLen]=0;}
        }
        return FLEXQL_ERROR;
    }
    return FLEXQL_OK;
}

extern "C" {

int flexql_open(const char *host,int port,FlexQL **out){
    if(!host||!out)return FLEXQL_ERROR;
    int fd=-1;

    if(isLocal(host)){
        int u=socket(AF_UNIX,SOCK_STREAM,0);
        if(u>=0){
            struct sockaddr_un ua{};
            ua.sun_family=AF_UNIX;
            strncpy(ua.sun_path,UNIX_SOCK,sizeof ua.sun_path-1);
            if(connect(u,(sockaddr*)&ua,sizeof ua)==0){
                fd=u;
                int sz=8*1024*1024;
                setsockopt(fd,SOL_SOCKET,SO_RCVBUF,&sz,sizeof sz);
                setsockopt(fd,SOL_SOCKET,SO_SNDBUF,&sz,sizeof sz);
            } else close(u);
        }
    }

    if(fd<0){
        fd=socket(AF_INET,SOCK_STREAM,0);
        if(fd<0)return FLEXQL_ERROR;
        int y=1; setsockopt(fd,IPPROTO_TCP,TCP_NODELAY,&y,sizeof y);
        int sz=8*1024*1024;
        setsockopt(fd,SOL_SOCKET,SO_RCVBUF,&sz,sizeof sz);
        setsockopt(fd,SOL_SOCKET,SO_SNDBUF,&sz,sizeof sz);
        struct sockaddr_in a{};
        a.sin_family=AF_INET; a.sin_port=htons((uint16_t)port);
        if(inet_pton(AF_INET,host,&a.sin_addr)<=0){close(fd);return FLEXQL_ERROR;}
        if(connect(fd,(sockaddr*)&a,sizeof a)<0){close(fd);return FLEXQL_ERROR;}
    }

    FlexQL *db=(FlexQL*)malloc(sizeof(FlexQL));
    if(!db){close(fd);return FLEXQL_ERROR;}
    db->fd=fd;
    db->rbufsz=RBUF_INIT;
    db->rbuf=(char*)malloc(db->rbufsz);
    if(!db->rbuf){close(fd);free(db);return FLEXQL_ERROR;}
    db->pending=0;
    db->filled=0;
    *out=db;
    return FLEXQL_OK;
}

int flexql_close(FlexQL *db){
    if(!db)return FLEXQL_ERROR;
    /* Drain remaining pipelined responses */
    while(db->pending > 0)
        drainOne(db, nullptr, nullptr, nullptr);
    close(db->fd);
    free(db->rbuf);
    free(db);
    return FLEXQL_OK;
}

int flexql_exec(FlexQL *db,const char *sql,
                int(*cb)(void*,int,char**,char**),
                void *arg,char **errmsg)
{
    if(!db||!sql){
        if(errmsg){const char *m="null arg";*errmsg=(char*)malloc(9);if(*errmsg)strcpy(*errmsg,m);}
        return FLEXQL_ERROR;
    }

    /* Detect INSERT for pipelining */
    size_t len=strlen(sql);
    bool isInsert = (len >= 6 &&
                     toupper((unsigned char)sql[0])=='I' &&
                     toupper((unsigned char)sql[1])=='N' &&
                     toupper((unsigned char)sql[2])=='S');

    /* Drain ALL pending if this call needs a callback or is non-INSERT */
    if (!isInsert || cb != nullptr) {
        while (db->pending > 0) {
            int rc = drainOne(db, nullptr, nullptr, nullptr);
            if (rc != FLEXQL_OK) {
                if(errmsg){const char *m="prev cmd failed";*errmsg=(char*)malloc(16);if(*errmsg)strcpy(*errmsg,m);}
                return FLEXQL_ERROR;
            }
        }
    }
    /* For INSERT: drain down to at most 1 pending (depth-1 pipeline) */
    else if (db->pending >= 1) {
        int rc = drainOne(db, nullptr, nullptr, nullptr);
        if (rc != FLEXQL_OK) {
            if(errmsg){const char *m="prev insert failed";*errmsg=(char*)malloc(20);if(*errmsg)strcpy(*errmsg,m);}
            return FLEXQL_ERROR;
        }
    }

    /* Send SQL */
    bool hasSemi=false;
    for(int i=(int)len-1;i>=0;i--){
        if(sql[i]==';'){hasSemi=true;break;}
        if(!isspace((unsigned char)sql[i]))break;
    }
    if(send(db->fd,sql,len,MSG_NOSIGNAL|(hasSemi?0:MSG_MORE))<0){
        if(errmsg){const char *m="send failed";*errmsg=(char*)malloc(12);if(*errmsg)strcpy(*errmsg,m);}
        return FLEXQL_ERROR;
    }
    if(!hasSemi&&send(db->fd,";",1,MSG_NOSIGNAL)<0){
        if(errmsg){const char *m="send failed";*errmsg=(char*)malloc(12);if(*errmsg)strcpy(*errmsg,m);}
        return FLEXQL_ERROR;
    }

    db->pending++;

    /* INSERT with no callback: return immediately (pipelined) */
    if (isInsert && cb == nullptr) {
        return FLEXQL_OK;
    }

    /* Non-INSERT or has callback: wait for response */
    return drainOne(db, cb, arg, errmsg);
}

void flexql_free(void *ptr){free(ptr);}

} /* extern "C" */
