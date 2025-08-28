self.onmessage = function (event) {
  const ReceivedData = event.data;
  SERVER_URL_js=ReceivedData.serverUrl;
  RANK_js=ReceivedData.rank;
  SIZE_js=ReceivedData.size;
  arg=String(ReceivedData.arg);
  importScripts('mpi.js');
};
console.log=function(message){
  self.postMessage(message);
}