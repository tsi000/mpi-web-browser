#ifndef MPI_H
#define MPI_H

#ifdef __cplusplus
extern "C" {
#endif

typedef int MPI_datatype;
#define MPI_CHAR 1
#define MPI_INT  4
#define MPI_DOUBLE  8


#define MPI_ANY_SOURCE 999999
#define MPI_COMM_WORLD 0

typedef int MPI_Comm;

typedef struct MPI_Status{
    int MPI_SOURCE;
    int MPI_TAG;
    int MPI_ERROR;
}MPI_Status;

int MPI_Comm_rank(MPI_Comm comm,int *rank);
int MPI_Comm_size(MPI_Comm comm,int *size);

int MPI_Init(int *argc,char ***argv);
int MPI_Finalize();

int MPI_Send(void *buf, int count,MPI_datatype type,int dest, int tag, MPI_Comm comm);
int MPI_Recv(void *buf, int count,MPI_datatype type,int source, int tag, MPI_Comm comm,struct MPI_Status *status);
int MPI_Sendrecv(void *sendbuf,int sendcount,MPI_datatype sendtype,int dest,int sendtag,
    void *recvbuf,int recvcount,MPI_datatype recvdata,int source,int recvtag,MPI_Comm comm,struct MPI_Status *status);

int MPI_Bcast(void *buf,int count,MPI_datatype type,int root,MPI_Comm comm);
int MPI_Scatter(void *send_data,int send_count,MPI_datatype send_data_type,void *recv_data,int recv_count,MPI_datatype recv_data_type,int root,MPI_Comm comm);
int MPI_Gather(void *send_data,int send_count,MPI_datatype send_data_type,void *recv_data,int recv_count,MPI_datatype recv_data_type,int root,MPI_Comm comm);

int MPI_Barrier(MPI_Comm comm);
int MPI_Wtime();

#ifdef __cplusplus
}
#endif

#endif /* MPI_H */