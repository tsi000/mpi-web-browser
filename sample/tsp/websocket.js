const url =document.getElementById("serverUrl").value;
var socket = new WebSocket(url);
//message id
const SENDSLOTS = 0x0;
const SENDROLE = 0x1;
const MPIRUN = 0x2;
const SENDRANK =0x3

socket.binaryType='arraybuffer'

socket.onopen = function(event) {
    let data=document.getElementById("input").value
    let id=SENDSLOTS;
    const binaryData = new Uint8Array([id,data]);
    socket.send(binaryData.buffer);
    document.getElementById("isconnect").value="Connected"
};

socket.onmessage=(event) =>{
  uint8Array=new Uint8Array(event.data);
  let array=new Array();

  let p;
  for (let i=0;i<5;i++){//binary to integer
    p=0;
    for (let j = 0; j < 4; j++) {
      p += uint8Array[4 * i + j] << (8 * j);
    }
    array.push(p);
  }
  let id=uint8Array[0];
  switch(id){
    case SENDROLE:
      setNodeRole(uint8Array);
      break;
    case SENDRANK:
      createWorker(uint8Array);
      break;
    default:
      console.log("invalid message!");
  }

};
    

socket.onerror = function(error) {
  console.error("error: " + error);
};

socket.onclose = function(event) {
  document.getElementById("isconnect").value="Disconnected"
};

function mpirun(){
  let data=document.getElementById("process").value;
  let arg=document.getElementById("arg").value;
  let id = MPIRUN;
  const binaryData = new Uint8Array([id,data,arg]);
  socket.send(binaryData.buffer);
}

function setNodeRole(array){
  //array[0]->id, array[1]->host or remote
  let role=array[1];
  switch(role){
    case 0:
          document.getElementById("node").value="RemoteNode"
          break;
    case 1:
      document.getElementById("node").value="HostNode";
      document.getElementById("run").disabled=false;
      break;
  }
}

function createWorker(array){
  //array[0]->id,array[1]->minrank,array[2]->maxrank,array[3]->size, array[4]->arg,
  let minrank=array[1];
  let maxrank=array[2];
  let size=array[3];
  let arg=array[4];
  const numWorkers = maxrank-minrank+1;
  const workers = [];
  for (let i = 0; i < numWorkers; i++) {
      const worker = new Worker('worker.js');
      workers.push(worker);
  }
  for (let i = 0; i < numWorkers; i++) {
    let myrank=i+minrank;
    sendworker={rank:myrank,
      size:size, 
      arg:arg,  
      serverUrl:url
    }
    workers[i].postMessage(sendworker); 
  }

  for (let i = 0; i < numWorkers; i++) {
    workers[i].onmessage = (event)=> {
      console.log(event.data);
    }
  }
}
