#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <emscripten/threading.h>
#include <emscripten/websocket.h>
#include"mpi.h"

#define Headersize 16
#define EM_CALLBACK_THREAD_CONTEXT_MAIN_RUNTIME_THREAD ((pthread_t)0x1)
#define TRANSPORT 0x0
#define BARRIER   0x1

typedef struct Header{
    int id;
    int source;
    int dest;
    int num;
}Header;

typedef struct recvData{
    Header head;  
    uint8_t *data;
    struct recvData *next;
}recvData;

typedef struct RunParam{
    int rank;
    int size;
    char *server_url;
    EMSCRIPTEN_WEBSOCKET_T wsocket;
    recvData *header;
    int waitflag;
}RunParam;

RunParam* param;
static pthread_mutex_t lock= PTHREAD_MUTEX_INITIALIZER;

/**/
EM_JS (void,set_serverUrl,(int ptr),{
    const lengthBytes = lengthBytesUTF8(SERVER_URL_js) + 1;
    stringToUTF8(SERVER_URL_js, ptr, lengthBytes);
});
EM_JS (void,set_rank,(int ptr),{
    HEAPU32[ptr>>2]=RANK_js;
});
EM_JS (void,set_size,(int ptr),{
    HEAPU32[ptr>>2]=SIZE_js;
});
//////////////////////////////////////////  

/**/
void start_wait(){
    pthread_mutex_lock(&lock);
    param->waitflag=0;
    pthread_mutex_unlock(&lock);
    while(param->waitflag==0)
        emscripten_futex_wait(&param->waitflag,0,1e9);
}
void end_wait(){
    pthread_mutex_lock(&lock);
    if(param->waitflag==0){
        param->waitflag=1;
        emscripten_futex_wake(&param->waitflag, INT_MAX);
    }
    pthread_mutex_unlock(&lock);
}
/////////////////////////////////////////////

/*WebSocket callback function*/
static EM_BOOL socket_on_open(int eventType, const EmscriptenWebSocketOpenEvent *e, void *userData) {
    Header a;
    a.id=BARRIER;
    a.source=param->rank;
    a.dest=0;
    a.num=0;
    emscripten_websocket_send_binary(e->socket,&a,sizeof(Header));
    return EM_TRUE;
}

static EM_BOOL socket_on_message(int eventType,const EmscriptenWebSocketMessageEvent* websocketEvent, void* userData) {
    if(websocketEvent->numBytes<Headersize){
        printf("error:RECV\n");
        return EM_FALSE;
    }

    recvData *recvdata = (recvData*)malloc(sizeof(recvData));
    if(recvdata == NULL) {
        printf("error:RECVDATA MALLOC failed\n");
        return EM_FALSE;
    }
    
    recvdata->data = (uint8_t*)malloc(websocketEvent->numBytes - sizeof(Header));
    if(recvdata->data == NULL) {
        printf("error:RECVDATA->data MALLOC failed\n");
        free(recvdata);  
        return EM_FALSE;
    }
    
    recvdata->next = NULL;
    
    memcpy(&(recvdata->head),websocketEvent->data,sizeof(Header));

    switch(recvdata->head.id){
        case TRANSPORT:
            memcpy(recvdata->data,websocketEvent->data+Headersize,websocketEvent->numBytes-Headersize);
            
            pthread_mutex_lock(&lock);
            if (!param->header) {
                param->header = recvdata;
            }
            else {
                recvData *t = param->header;
                while (t->next) t = t->next;
                t->next = recvdata;
            }  
            pthread_mutex_unlock(&lock);
            break;
        case BARRIER:
            break;
        default :  
            printf("invalid data\n");
            break;
    }
    end_wait();
    return EM_TRUE;
}

static EM_BOOL socket_on_close(int eventType, const EmscriptenWebSocketCloseEvent *e, void *userData) {
    return EM_TRUE;
}
/////////////////////////////////////////

/*send recv Message function*/
int sendMessage(void *buf, int count,MPI_datatype type,int dest, int tag, int comm){
    typedef struct sendData{
        Header head;
        uint8_t data[]; 
    }sendData;
    int sendsize = sizeof(Header)+count*type;
    sendData *b=(sendData*)malloc(sendsize);

    b->head.id=TRANSPORT;
    b->head.source = param->rank;
    b->head.dest = dest;
    b->head.num = count;

    uint8_t *p_data;
    p_data=(uint8_t *)b->data;
    memcpy(p_data,buf,type*count);

    emscripten_websocket_send_binary(param->wsocket,b,sendsize);  
    free(b);
    return 0;
}

int recvMessage(void *buf, int count,MPI_datatype type,int source, int tag, int comm,struct MPI_Status *status){
    if(buf == NULL || count <= 0) {
        printf("error: Invalid receive parameters\n");
        return -1;
    }
    
    recvData *prev=NULL;
    recvData *b;
    while(1){
        b=param->header;
        prev=0;
        pthread_mutex_lock(&lock);
        while(b){
            if(source == MPI_ANY_SOURCE){
                if(b->head.num&&b->data){
                    memcpy(buf,b->data,type*count);
                    param->header =b->next;
                    b->next=0;
                    status->MPI_SOURCE=b->head.source;
                    free(b->data);
                    free(b);
                    pthread_mutex_unlock(&lock);
                    return 0;
                }
                if(b->next){
                    prev=b;
                    b=b->next;
                }else 
                    break;
            }
            else{
                if(b->head.source==source){
                    if(prev)prev->next=b->next;
                    else param->header =b->next;
                    b->next=0;
                    memcpy(buf,b->data,type*count);  
                    free(b->data);
                    free(b);
                    pthread_mutex_unlock(&lock);
                    return 0;
                }
                if(b->next){
                    prev=b;
                    b=b->next;
                }else break;   
            }
        }
        pthread_mutex_unlock(&lock);
        start_wait();
    }
}
////////////////////////////////////////////////

/*MPI function*/
int MPI_Init(int *argc,char ***argv){
    param=(RunParam*)malloc(sizeof(RunParam));
    if(param == NULL) {
        printf("error: Failed to allocate RunParam\n");
        return -1;
    }

    set_rank(&param->rank);
    set_size(&param->size);
    param->server_url=(char *)malloc(256);
    if(param->server_url == NULL) {
        printf("error: Failed to allocate server_url\n");
        free(param);
        return -1;
    }

    set_serverUrl(param->server_url);
    param->header = NULL;  
    param->waitflag = 0;   

    EmscriptenWebSocketCreateAttributes attr;
    emscripten_websocket_init_create_attributes(&attr);
    attr.url=param->server_url;

    param->wsocket = emscripten_websocket_new(&attr);    
    emscripten_websocket_set_onopen_callback_on_thread(param->wsocket, 0, socket_on_open, EM_CALLBACK_THREAD_CONTEXT_MAIN_RUNTIME_THREAD);
    emscripten_websocket_set_onmessage_callback_on_thread(param->wsocket, 0, socket_on_message, EM_CALLBACK_THREAD_CONTEXT_MAIN_RUNTIME_THREAD);
    emscripten_websocket_set_onclose_callback(param->wsocket,0,socket_on_close);

    start_wait();
    return 0;
}

int MPI_Finalize(){
    Header a;
    a.id=BARRIER;
    a.source=param->rank;
    a.dest=0;
    a.num=0;
    emscripten_websocket_send_binary(param->wsocket,&a,sizeof(Header));
    start_wait();

    emscripten_websocket_close(param->wsocket,1000,"Normal closure");
    emscripten_websocket_delete(param->wsocket);

    recvData *current = param->header;
    while(current) {
        recvData *next = current->next;
        free(current->data);
        free(current);
        current = next;
    }

    free(param->server_url);
    free(param);
    param = NULL;
    return 0;
}

int MPI_Comm_rank(MPI_Comm comm,int *rank){
    memcpy(rank,&param->rank,sizeof(int));
    return 0;
}

int MPI_Comm_size(MPI_Comm comm,int *size){
    memcpy(size,&param->size,sizeof(int));
    return 0;
}

int MPI_Send(void *buf, int count,MPI_datatype type,int dest, int tag, MPI_Comm comm){   
    return sendMessage(buf,count,type,dest,tag,comm);
}

int MPI_Recv(void *buf, int count,MPI_datatype type,int source, int tag, MPI_Comm comm,struct MPI_Status *status){
    return  recvMessage(buf, count, type, source, tag, comm, status);
}


int MPI_Sendrecv(void *sendbuf,int sendcount,MPI_datatype sendtype,int dest,int sendtag,void *recvbuf,int recvcount,MPI_datatype recvtype,int source,int recvtag,MPI_Comm comm,struct MPI_Status *status){
    sendMessage(sendbuf,sendcount,sendtype,dest,0,0);
    recvMessage(recvbuf,recvcount,recvtype,source,0,0,status);
    return 0;
}

int MPI_Bcast(void *buf,int count,MPI_datatype type,int root,MPI_Comm comm){
        if(param->rank==root){
            for (int i=0;i<param->size;i++){
                if(i!=root)
                    sendMessage(buf,count,type,i,0,0 );
            }
        }else{
            recvMessage(buf,count,type,root,0,0,0);
        }
        return 0;
};

int MPI_Scatter(void *send_data,int send_count,MPI_datatype send_data_type,void *recv_data,int recv_count,MPI_datatype recv_data_type,int root,MPI_Comm comm){
    int send_len= send_count*send_data_type;
    int recv_len= recv_count*recv_data_type;

    if(param->rank==root){
        for(int i=0;i<param->size;i++){
        if(i!=root)
            sendMessage((char*)send_data+(i*send_len),send_count,send_data_type,root,0,0);
        else memcpy(recv_data,(char*)send_data+(i*send_len),recv_len);
        }   
    }else{
        recvMessage(recv_data,recv_count,recv_data_type,root,0,0,NULL);
    }
return 0;
};

int MPI_Gather(void *send_data,int send_count,MPI_datatype send_data_type,void *recv_data,int recv_count,MPI_datatype recv_data_type,int root,MPI_Comm comm){
    int send_len= send_count*send_data_type;
    int recv_len= recv_count*recv_data_type;
    if(param->rank==root){
        for(int i=0;i<param->size;i++){
            if(i!=root)
                recvMessage((char*)recv_data+(i*recv_len),recv_count,recv_data_type,i,0,0,0);
            else memcpy((char*)recv_data+(i*recv_len),send_data,send_len);
        }   
    }
    else{
        sendMessage(send_data,send_count,send_data_type,root,0,0);
    }
    return 0;
};

int MPI_Barrier(int comm){
    return 0;
};
int MPI_Wtime(){
    struct timeval time;
    gettimeofday(&time,NULL);
    return time.tv_sec;
}
///////////////////////////////////////